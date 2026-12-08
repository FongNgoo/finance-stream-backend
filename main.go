// Backend demo: sinh hóa đơn giả lập -> luật nghiệp vụ + điểm AI -> API cho dashboard.
// Chỉ dùng thư viện chuẩn của Go để dễ chạy; mở rộng dần (xem README).
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// ---------- Mô hình dữ liệu ----------

type Invoice struct {
	ID        string    `json:"invoice_id"`
	Customer  string    `json:"customer_id"`
	Lines     int       `json:"lines"`
	Quantity  int       `json:"quantity"`
	UnitPrice float64   `json:"unit_price"`
	Total     float64   `json:"total"`
	Time      time.Time `json:"timestamp"`
}

type Alert struct {
	Invoice
	Score    float64  `json:"anomaly_score"`
	Severity string   `json:"severity"`
	Reasons  []string `json:"reasons"`
}

type record struct {
	t       time.Time
	total   float64
	flagged bool
}

// ---------- Lưu trữ trong bộ nhớ (sau này: Redis + PostgreSQL) ----------

const (
	maxRecords   = 20000
	maxAlerts    = 200
	bucketSecond = 10
)

type Store struct {
	mu        sync.RWMutex
	records   []record
	alerts    []Alert // mới nhất ở cuối
	processed int
	flagged   int
}

func (s *Store) add(inv Invoice, alert *Alert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, record{inv.Time, inv.Total, alert != nil})
	if len(s.records) > maxRecords {
		s.records = s.records[len(s.records)-maxRecords:]
	}
	s.processed++
	if alert != nil {
		s.flagged++
		s.alerts = append(s.alerts, *alert)
		if len(s.alerts) > maxAlerts {
			s.alerts = s.alerts[len(s.alerts)-maxAlerts:]
		}
	}
}

// ---------- Gọi AI service ----------

var (
	aiURL    = getenv("AI_URL", "http://localhost:8001")
	aiClient = &http.Client{Timeout: time.Second}
	aiOnline atomic.Bool
)

func scoreAI(inv Invoice) (float64, error) {
	body, _ := json.Marshal(map[string]any{
		"lines": inv.Lines, "quantity": inv.Quantity,
		"unit_price": inv.UnitPrice, "total": inv.Total,
	})
	resp, err := aiClient.Post(aiURL+"/score", "application/json", bytes.NewReader(body))
	if err != nil {
		aiOnline.Store(false)
		return 0, err
	}
	defer resp.Body.Close()
	var out struct {
		Score float64 `json:"score"`
	}
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil {
		aiOnline.Store(false)
		return 0, fmt.Errorf("ai service status %d", resp.StatusCode)
	}
	aiOnline.Store(true)
	return out.Score, nil
}

// ---------- Luật nghiệp vụ + kết hợp điểm AI ----------

const (
	maxNormalPrice = 30.0
	maxNormalQty   = 200
	aiThreshold    = 0.6
)

var seen = map[string]time.Time{} // chỉ runner dùng -> không cần khóa

func evaluate(inv Invoice) *Alert {
	var reasons []string

	if _, dup := seen[inv.ID]; dup {
		reasons = append(reasons, "Hóa đơn trùng mã "+inv.ID)
	}
	seen[inv.ID] = inv.Time
	if len(seen) > 5000 {
		for k, t := range seen {
			if inv.Time.Sub(t) > 10*time.Minute {
				delete(seen, k)
			}
		}
	}
	if inv.UnitPrice > maxNormalPrice {
		reasons = append(reasons, fmt.Sprintf("Đơn giá %.1f cao gấp %.1f lần ngưỡng thông thường",
			inv.UnitPrice, inv.UnitPrice/maxNormalPrice))
	}
	if inv.Quantity > maxNormalQty {
		reasons = append(reasons, fmt.Sprintf("Số lượng %d vượt ngưỡng %d", inv.Quantity, maxNormalQty))
	}

	score, err := scoreAI(inv)
	if err == nil && score >= aiThreshold {
		reasons = append(reasons, fmt.Sprintf("Mô hình AI đánh giá bất thường (điểm %.2f)", score))
	}

	if len(reasons) == 0 {
		return nil
	}
	sev := "medium"
	if score >= 0.75 || len(reasons) >= 2 {
		sev = "high"
	}
	return &Alert{Invoice: inv, Score: score, Severity: sev, Reasons: reasons}
}

// ---------- Bộ sinh hóa đơn giả lập (sau này: replay dataset / ERPNext) ----------

func generate(counter int, last *Invoice) Invoice {
	// ~6% bất thường: hóa đơn trùng, giá cao, hoặc số lượng lớn
	if rand.Float64() < 0.06 && last != nil {
		switch rand.Intn(3) {
		case 0:
			dup := *last
			dup.Time = time.Now().UTC()
			return dup
		case 1:
			inv := normalInvoice(counter)
			inv.UnitPrice = round2(inv.UnitPrice * (8 + rand.Float64()*7))
			inv.Total = round2(float64(inv.Quantity) * inv.UnitPrice)
			return inv
		default:
			inv := normalInvoice(counter)
			inv.Quantity = 300 + rand.Intn(600)
			inv.Total = round2(float64(inv.Quantity) * inv.UnitPrice)
			return inv
		}
	}
	return normalInvoice(counter)
}

// Cùng phân phối với dữ liệu train trong ai-service/main.py
func normalInvoice(counter int) Invoice {
	lines := 1 + rand.Intn(8)
	qty := lines + rand.Intn(17)
	price := round2(0.5 + rand.Float64()*24.5)
	return Invoice{
		ID:        fmt.Sprintf("INV%06d", counter),
		Customer:  fmt.Sprintf("C%04d", 1000+rand.Intn(300)),
		Lines:     lines,
		Quantity:  qty,
		UnitPrice: price,
		Total:     round2(float64(qty) * price),
		Time:      time.Now().UTC(),
	}
}

func round2(v float64) float64 { return float64(int(v*100+0.5)) / 100 }

func runPipeline(store *Store) {
	queue := make(chan Invoice, 100) // hàng đợi: sau này thay bằng Kafka/NATS
	go func() {
		var last *Invoice
		for i := 1; ; i++ {
			inv := generate(i, last)
			last = &inv
			queue <- inv
			time.Sleep(500 * time.Millisecond)
		}
	}()
	for inv := range queue {
		store.add(inv, evaluate(inv))
	}
}

// ---------- HTTP API ----------

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func cors(next http.Handler) http.Handler {
	origin := getenv("ALLOWED_ORIGIN", "*") // production: đặt đúng domain GitHub Pages
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func intParam(r *http.Request, key string, def, lo, hi int) int {
	v, err := strconv.Atoi(r.URL.Query().Get(key))
	if err != nil {
		return def
	}
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func aiStatus() string {
	if aiOnline.Load() {
		return "online"
	}
	return "offline"
}

func main() {
	store := &Store{}
	go runPipeline(store)

	mux := http.NewServeMux()

	mux.HandleFunc("/api/v1/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"status": "ok", "ai_service": aiStatus()})
	})

	mux.HandleFunc("/api/v1/latest", func(w http.ResponseWriter, r *http.Request) {
		store.mu.RLock()
		defer store.mu.RUnlock()
		cut := time.Now().UTC().Add(-time.Minute)
		var rev float64
		var n, a int
		for i := len(store.records) - 1; i >= 0 && store.records[i].t.After(cut); i-- {
			rev += store.records[i].total
			n++
			if store.records[i].flagged {
				a++
			}
		}
		writeJSON(w, map[string]any{
			"timestamp":      time.Now().UTC(),
			"revenue_1m":     round2(rev),
			"invoices_1m":    n,
			"alerts_1m":      a,
			"invoices_total": store.processed,
			"alerts_total":   store.flagged,
			"ai_service":     aiStatus(),
		})
	})

	mux.HandleFunc("/api/v1/history", func(w http.ResponseWriter, r *http.Request) {
		minutes := intParam(r, "minutes", 10, 1, 120)
		step := bucketSecond * time.Second
		now := time.Now().UTC().Truncate(step)
		n := minutes * 60 / bucketSecond
		start := now.Add(-time.Duration(n-1) * step)

		type point struct {
			Time     time.Time `json:"time"`
			Revenue  float64   `json:"revenue"`
			Invoices int       `json:"invoices"`
			Alerts   int       `json:"alerts"`
		}
		points := make([]point, n)
		for i := range points {
			points[i].Time = start.Add(time.Duration(i) * step)
		}
		store.mu.RLock()
		for _, rec := range store.records {
			if rec.t.Before(start) {
				continue
			}
			i := int(rec.t.Sub(start) / step)
			if i < 0 || i >= n {
				continue
			}
			points[i].Revenue += rec.total
			points[i].Invoices++
			if rec.flagged {
				points[i].Alerts++
			}
		}
		store.mu.RUnlock()
		for i := range points {
			points[i].Revenue = round2(points[i].Revenue)
		}
		writeJSON(w, map[string]any{"bucket_seconds": bucketSecond, "points": points})
	})

	mux.HandleFunc("/api/v1/alerts", func(w http.ResponseWriter, r *http.Request) {
		limit := intParam(r, "limit", 20, 1, maxAlerts)
		store.mu.RLock()
		defer store.mu.RUnlock()
		out := []Alert{}
		for i := len(store.alerts) - 1; i >= 0 && len(out) < limit; i-- {
			out = append(out, store.alerts[i])
		}
		writeJSON(w, map[string]any{"alerts": out})
	})

	addr := ":" + getenv("PORT", "8000")
	log.Printf("backend listening on %s (AI_URL=%s)", addr, aiURL)
	log.Fatal(http.ListenAndServe(addr, cors(mux)))
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
