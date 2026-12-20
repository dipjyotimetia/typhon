package mockserver

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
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
		writeJSON(w, http.StatusOK, s.Snapshot())
	})
	mux.HandleFunc("POST /mock/reset", func(w http.ResponseWriter, _ *http.Request) {
		s.Reset()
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
	o, err := s.work(r.Context(), ep)
	if rejected(err) {
		s.rejectHTTP(w, entry, start, ep, in, o.queued)
		return
	}
	if err != nil {
		s.cancelled(ep, entry, start, o.queued, in) // client went away
		return
	}
	if o.fail != nil && o.fail.kind != "status" {
		raw, _ := json.Marshal(body)
		s.failHTTP(w, entry, start, ep, in, o, status, raw)
		return
	}
	var raw []byte
	kind := ""
	if o.fail != nil {
		status, kind = o.fail.status, o.fail.key
		raw = s.bodies[ep].failed
		if o.fail.retryAfter != "" {
			w.Header().Set("Retry-After", o.fail.retryAfter)
		}
	} else {
		raw, _ = json.Marshal(body)
		if status >= 400 {
			kind = statusKey(status)
		}
	}
	service := time.Since(start) - o.queued
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Server-Timing", serverTiming(service))
	w.WriteHeader(status)
	n, _ := w.Write(raw)
	s.stats.Observe(ep, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Failed: status >= 400, Kind: kind, Stall: o.stall, In: in, Out: n})
}

// failHTTP ends a request with a scripted connection-level error, and
// records it: reset closes the connection with a TCP RST, hang (after
// work held it) closes it without an answer, truncate sends the headers
// of the answer it would have given (status, raw) and half its body,
// then closes.
func (s *Server) failHTTP(w http.ResponseWriter, entry, start time.Time, ep string, in int, o outcome, status int, raw []byte) {
	service := time.Since(start) - o.queued
	var prefix []byte
	if o.fail.kind == "truncate" {
		prefix = truncatedResponse(status, raw)
	}
	n := abortConn(w, o.fail.kind == "reset", prefix)
	s.stats.Observe(ep, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: o.fail.key, Stall: o.stall, In: in, Out: n})
}

// truncatedResponse is an HTTP/1.1 response whose Content-Length promises
// all of body but which carries only its first half.
func truncatedResponse(status int, body []byte) []byte {
	b := make([]byte, 0, 128+len(body)/2)
	b = append(b, "HTTP/1.1 "...)
	b = strconv.AppendInt(b, int64(status), 10)
	b = append(b, ' ')
	b = append(b, http.StatusText(status)...)
	b = append(b, "\r\nContent-Type: application/json\r\nContent-Length: "...)
	b = strconv.AppendInt(b, int64(len(body)), 10)
	b = append(b, "\r\n\r\n"...)
	return append(b, body[:len(body)/2]...)
}

// abortConn takes the connection from the HTTP server, writes prefix (if
// any), and closes it: with a TCP RST when rst is set. It returns the
// body bytes written. Without a hijackable connection it aborts the
// handler, which closes the connection too.
func abortConn(w http.ResponseWriter, rst bool, prefix []byte) int {
	hj, ok := w.(http.Hijacker)
	if !ok {
		panic(http.ErrAbortHandler)
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	n := 0
	if len(prefix) > 0 {
		n, _ = conn.Write(prefix)
		if i := bytes.Index(prefix, []byte("\r\n\r\n")); i >= 0 {
			n = max(n-(i+4), 0)
		}
	}
	if rst {
		setLingerZero(conn)
	}
	_ = conn.Close()
	return n
}

// setLingerZero makes closing c send a RST instead of a FIN.
func setLingerZero(c net.Conn) {
	if u, ok := c.(interface{ Unwrap() net.Conn }); ok {
		c = u.Unwrap()
	}
	if tcp, ok := c.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
}

// rejectHTTP answers a request ep's capacity turned away with its
// overflow status, and records it.
func (s *Server) rejectHTTP(w http.ResponseWriter, entry, start time.Time, ep string, in int, queued time.Duration) {
	raw := s.bodies[ep].rejected
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(s.beh.overflowStatus(ep))
	n, _ := w.Write(raw)
	s.stats.Observe(ep, Observation{Service: time.Since(start) - queued, Queue: queued, Total: time.Since(entry), Rejected: true, Kind: "rejected", In: in, Out: n})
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
	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	if page < 1 {
		page = 1
	}
	per := 20
	if v, err := strconv.Atoi(q.Get("per_page")); err == nil {
		per = min(max(v, 1), 100)
	}
	term := strings.ToLower(strings.TrimSpace(q.Get("q")))
	items, total := s.productPage(page, per, term)
	body := map[string]any{"page": page, "per_page": per, "total": total, "items": items}
	// The link to the next page is new: it is added for a client that
	// asks for pages (per_page or q) or a config that sizes payloads, so
	// an existing config answers as before.
	if s.catalog != nil || q.Has("per_page") || q.Has("q") {
		if next := nextPage(page, per, total, term); next != "" {
			body["next"] = next
		}
	}
	s.reply(w, r, entry, EPProducts, 0, http.StatusOK, body)
}

func (s *Server) handleProduct(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		s.reply(w, r, entry, EPProduct, 0, http.StatusNotFound, map[string]string{"error": "no such product"})
		return
	}
	s.reply(w, r, entry, EPProduct, 0, http.StatusOK, s.product(id))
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
	o, err := s.work(r.Context(), EPWSConnect)
	if rejected(err) {
		s.rejectHTTP(w, entry, entry, EPWSConnect, 0, o.queued)
		return
	}
	if err != nil {
		s.cancelled(EPWSConnect, entry, entry, o.queued, 0)
		return
	}
	if o.fail != nil {
		if o.fail.kind != "status" {
			s.failHTTP(w, entry, entry, EPWSConnect, 0, o, 0, nil)
			return
		}
		if o.fail.retryAfter != "" {
			w.Header().Set("Retry-After", o.fail.retryAfter)
		}
		http.Error(w, "scripted failure", o.fail.status)
		s.stats.Observe(EPWSConnect, Observation{Service: time.Since(entry) - o.queued, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: o.fail.key, Stall: o.stall})
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	service := time.Since(entry) - o.queued
	kind := ""
	if err != nil {
		kind = "upgrade"
	}
	s.stats.Observe(EPWSConnect, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Failed: err != nil, Kind: kind, Stall: o.stall})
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
		o, err := s.work(ctx, EPWSMessage)
		var out []byte
		kind := o.kind()
		switch {
		case rejected(err):
			out = []byte(`{"type":"error","error":"over capacity"}`)
			kind = "rejected"
		case err != nil:
			s.cancelled(EPWSMessage, start, start, o.queued, len(msg))
			return
		case o.fail != nil && o.fail.kind == "close":
			s.stats.Observe(EPWSMessage, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Failed: true, Kind: kind, Stall: o.stall, In: len(msg)})
			_ = c.Close(o.fail.closeCode, "scripted failure")
			return
		case o.fail != nil && o.fail.kind == "reset":
			s.stats.Observe(EPWSMessage, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Failed: true, Kind: kind, Stall: o.stall, In: len(msg)})
			_ = c.CloseNow()
			return
		case o.fail != nil:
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
		service := time.Since(start) - o.queued
		if err := c.Write(ctx, websocket.MessageText, out); err != nil {
			return
		}
		s.stats.Observe(EPWSMessage, Observation{
			Service: service, Queue: o.queued, Total: time.Since(start),
			Failed: o.fail != nil, Rejected: rejected(err), Kind: kind, Stall: o.stall, In: len(msg), Out: len(out),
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
