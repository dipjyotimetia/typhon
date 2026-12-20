package mockserver

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// catalogSize is how many products a listing pages through. Any positive
// id is a product, so plans can use run-unique numbers as ids.
const catalogSize = 500

type product struct {
	ID          int     `json:"id"`
	SKU         string  `json:"sku"`
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Price       float64 `json:"price"`
	Stock       int     `json:"stock"`
	Category    string  `json:"category"`
}

var categories = []string{"books", "garden", "kitchen", "music", "outdoor", "toys"}

func productByID(id int) product {
	return product{
		ID:          id,
		SKU:         fmt.Sprintf("SKU-%05d", id),
		Name:        fmt.Sprintf("Product %d", id),
		Description: "A sturdy, well reviewed item from the mock catalogue, kept short so responses stay realistic.",
		Price:       float64(499+(id*137)%9500) / 100,
		Stock:       (id * 31) % 200,
		Category:    categories[id%len(categories)],
	}
}

var idSeq atomic.Uint64

func nextID(prefix string) string {
	return fmt.Sprintf("%s_%08d", prefix, idSeq.Add(1))
}

func (s *Server) httpRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /mock/stats", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.stats.Snapshot())
	})
	mux.HandleFunc("POST /mock/reset", func(w http.ResponseWriter, _ *http.Request) {
		s.stats.Reset()
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
	})
	mux.HandleFunc("GET /mock/config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(s.cfg.JSON())
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		s.stats.WritePrometheus(w)
	})

	mux.HandleFunc("POST /api/login", s.handleLogin)
	mux.HandleFunc("GET /api/products", s.handleProducts)
	mux.HandleFunc("GET /api/products/{id}", s.handleProduct)
	mux.HandleFunc("POST /api/cart", s.handleCart)
	mux.HandleFunc("POST /api/checkout", s.handleCheckout)
	mux.HandleFunc("GET /ws/chat", s.handleChat)
	return mux
}

// reply sleeps ep's service time, then writes status and body unless the
// draw is a scripted error, and records the request. A status of 400 or
// more is recorded as an error (a 4xx the client caused is one too).
// entry is when the handler was entered: the request's total time runs
// from it.
func (s *Server) reply(w http.ResponseWriter, r *http.Request, entry time.Time, ep string, in int, status int, body any) {
	start := time.Now()
	failed, queued, err := s.work(r.Context(), ep)
	if rejected(err) {
		s.rejectHTTP(w, entry, start, ep, in, queued)
		return
	}
	if err != nil {
		s.cancelled(ep, entry, start, queued, in) // client went away
		return
	}
	var raw []byte
	if failed {
		status = s.beh.errorStatus(ep)
		raw = s.bodies[ep].failed
	} else {
		raw, _ = json.Marshal(body)
	}
	service := time.Since(start) - queued
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Server-Timing", serverTiming(service))
	w.WriteHeader(status)
	n, _ := w.Write(raw)
	s.stats.Observe(ep, Observation{Service: service, Queue: queued, Total: time.Since(entry), Failed: status >= 400, In: in, Out: n})
}

// rejectHTTP answers a request ep's capacity turned away with its
// overflow status, and records it.
func (s *Server) rejectHTTP(w http.ResponseWriter, entry, start time.Time, ep string, in int, queued time.Duration) {
	raw := s.bodies[ep].rejected
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(s.beh.overflowStatus(ep))
	n, _ := w.Write(raw)
	s.stats.Observe(ep, Observation{Service: time.Since(start) - queued, Queue: queued, Total: time.Since(entry), Rejected: true, In: in, Out: n})
}

// serverTiming is the Server-Timing header value for a service time, in
// ms with three decimals, built without fmt on the request path.
func serverTiming(service time.Duration) string {
	b := make([]byte, 0, 24)
	b = append(b, "app;dur="...)
	b = strconv.AppendFloat(b, float64(service.Microseconds())/1000, 'f', 3, 64)
	return string(b)
}

// cannedBodies are an endpoint's fixed error bodies, marshalled once.
type cannedBodies struct {
	failed, rejected []byte
}

func newCannedBodies() map[string]cannedBodies {
	out := make(map[string]cannedBodies, len(EndpointNames))
	for _, ep := range EndpointNames {
		f, _ := json.Marshal(map[string]string{"error": "scripted failure", "endpoint": ep})
		r, _ := json.Marshal(map[string]string{"error": "over capacity", "endpoint": ep})
		out[ep] = cannedBodies{failed: f, rejected: r}
	}
	return out
}

func readBody(r *http.Request) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r.Body, 1<<20))
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	raw, _ := readBody(r)
	var req struct {
		User string `json:"user"`
	}
	if json.Unmarshal(raw, &req) != nil || req.User == "" {
		s.reply(w, r, entry, EPLogin, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"user": "..."}`})
		return
	}
	s.reply(w, r, entry, EPLogin, len(raw), http.StatusOK, map[string]any{
		"token":      "tok_" + req.User + "_" + strconv.FormatUint(idSeq.Add(1), 36),
		"user":       req.User,
		"expires_in": 3600,
	})
}

func (s *Server) handleProducts(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	const per = 20
	items := make([]product, 0, per)
	for i := range per {
		id := ((page-1)*per+i)%catalogSize + 1
		items = append(items, productByID(id))
	}
	s.reply(w, r, entry, EPProducts, 0, http.StatusOK, map[string]any{"page": page, "per_page": per, "total": catalogSize, "items": items})
}

func (s *Server) handleProduct(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		s.reply(w, r, entry, EPProduct, 0, http.StatusNotFound, map[string]string{"error": "no such product"})
		return
	}
	s.reply(w, r, entry, EPProduct, 0, http.StatusOK, productByID(id))
}

func authorized(r *http.Request) bool {
	return strings.HasPrefix(r.Header.Get("Authorization"), "Bearer tok_")
}

func (s *Server) handleCart(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	raw, _ := readBody(r)
	if !authorized(r) {
		s.reply(w, r, entry, EPCart, len(raw), http.StatusUnauthorized, map[string]string{"error": "missing bearer token"})
		return
	}
	var req struct {
		SKU string `json:"sku"`
		Qty int    `json:"qty"`
	}
	if json.Unmarshal(raw, &req) != nil || req.SKU == "" {
		s.reply(w, r, entry, EPCart, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"sku": "...", "qty": N}`})
		return
	}
	if req.Qty < 1 {
		req.Qty = 1
	}
	s.reply(w, r, entry, EPCart, len(raw), http.StatusCreated, map[string]any{
		"cart_id": nextID("cart"),
		"items":   []map[string]any{{"sku": req.SKU, "qty": req.Qty}},
	})
}

func (s *Server) handleCheckout(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	raw, _ := readBody(r)
	if !authorized(r) {
		s.reply(w, r, entry, EPCheckout, len(raw), http.StatusUnauthorized, map[string]string{"error": "missing bearer token"})
		return
	}
	var req struct {
		CartID string `json:"cart_id"`
	}
	if json.Unmarshal(raw, &req) != nil || req.CartID == "" {
		s.reply(w, r, entry, EPCheckout, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"cart_id": "..."}`})
		return
	}
	s.reply(w, r, entry, EPCheckout, len(raw), http.StatusOK, map[string]any{
		"order_id": nextID("ord"),
		"cart_id":  req.CartID,
		"status":   "confirmed",
	})
}

// handleChat is a WebSocket chat room of one: a message containing "join"
// is answered {"type":"joined"}, any other with {"type":"ack","echo":...},
// each after ws.message's service time.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	failed, queued, err := s.work(r.Context(), EPWSConnect)
	if rejected(err) {
		s.rejectHTTP(w, entry, entry, EPWSConnect, 0, queued)
		return
	}
	if err != nil {
		s.cancelled(EPWSConnect, entry, entry, queued, 0)
		return
	}
	if failed {
		st := s.beh.errorStatus(EPWSConnect)
		http.Error(w, "scripted failure", st)
		s.stats.Observe(EPWSConnect, Observation{Service: time.Since(entry) - queued, Queue: queued, Total: time.Since(entry), Failed: true})
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	service := time.Since(entry) - queued
	s.stats.Observe(EPWSConnect, Observation{Service: service, Queue: queued, Total: time.Since(entry), Failed: err != nil})
	if err != nil {
		return
	}
	defer c.CloseNow()
	c.SetReadLimit(1 << 20)
	ctx := r.Context()
	for {
		typ, msg, err := c.Read(ctx)
		if err != nil {
			return
		}
		start := time.Now()
		failed, queued, err := s.work(ctx, EPWSMessage)
		var out []byte
		switch {
		case rejected(err):
			out = []byte(`{"type":"error","error":"over capacity"}`)
		case err != nil:
			s.cancelled(EPWSMessage, start, start, queued, len(msg))
			return
		case failed:
			out = []byte(`{"type":"error","error":"scripted failure"}`)
		case strings.Contains(string(msg), "join"):
			out, _ = json.Marshal(map[string]string{"type": "joined", "room": "lobby", "session": nextID("ws")})
		default:
			echo := string(msg)
			if typ == websocket.MessageBinary {
				echo = strconv.Itoa(len(msg)) + " binary bytes"
			}
			out, _ = json.Marshal(map[string]string{"type": "ack", "echo": echo})
		}
		service := time.Since(start) - queued
		if err := c.Write(ctx, websocket.MessageText, out); err != nil {
			return
		}
		s.stats.Observe(EPWSMessage, Observation{
			Service: service, Queue: queued, Total: time.Since(start),
			Failed: failed, Rejected: rejected(err), In: len(msg), Out: len(out),
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
