// Package refserver is the reference target behind the refserver command and
// `typhon demo-server`: an HTTP echo with scripted latency, a control
// API and a gRPC echo, with a ground-truth log of service times (SPEC-06).
package refserver

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/dipjyotimetia/typhon/internal/admission"
)

// Config configures a Server.
type Config struct {
	// HTTPAddr is the HTTP listen address.
	HTTPAddr string
	// GRPCAddr is the gRPC listen address; empty serves no gRPC.
	GRPCAddr string
	// TruthPath, when set, is a JSONL file the ground-truth service times
	// are appended to.
	TruthPath string
	// RingCap is how many truth records /control/truth keeps in memory;
	// 0 means 10,000.
	RingCap int
}

// Server hosts HTTP echo, control API, and coordinates gRPC.
type Server struct {
	// HTTPAddr and GRPCAddr are the listen addresses; Start replaces
	// them with the bound addresses.
	HTTPAddr string
	GRPCAddr string

	script *scriptState
	truth  *truthLog

	httpSrv *http.Server
	grpcSrv *grpc.Server
	wg      sync.WaitGroup
	// done is closed by Close, ending Start's shutdown watcher.
	done      chan struct{}
	closeOnce sync.Once
}

// NewServer builds a server with default script seed.
func NewServer(cfg Config) (*Server, error) {
	t, err := newTruthLog(cfg.TruthPath, cmp.Or(cfg.RingCap, 10_000))
	if err != nil {
		return nil, err
	}
	return &Server{
		HTTPAddr: cfg.HTTPAddr,
		GRPCAddr: cfg.GRPCAddr,
		script:   newScriptState(0),
		truth:    t,
		done:     make(chan struct{}),
	}, nil
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /control/health", s.handleHealth)
	mux.HandleFunc("POST /control/script", s.handleScript)
	mux.HandleFunc("GET /control/truth", s.handleTruth)
	mux.HandleFunc("GET /http/echo", s.handleHTTPEcho)
	mux.HandleFunc("POST /http/echo", s.handleHTTPEcho)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) handleScript(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.script.apply(raw); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.script.snapshot())
}

func (s *Server) handleTruth(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if q := r.URL.Query().Get("limit"); q != "" {
		_, _ = fmt.Sscan(q, &limit)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"records": s.truth.query(limit),
	})
}

func (s *Server) handleHTTPEcho(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	if s.script.shouldReset() {
		hj, ok := w.(http.Hijacker)
		if ok {
			conn, _, _ := hj.Hijack()
			if conn != nil {
				_ = conn.Close()
				return
			}
		}
		http.Error(w, "connection reset", http.StatusInternalServerError)
		return
	}

	lim, overflow := s.script.admission()
	queued, err := lim.Acquire(r.Context())
	if errors.Is(err, admission.ErrRejected) {
		http.Error(w, "over capacity", overflow)
		s.truth.append(TruthRecord{
			Transport:  "http",
			Method:     r.Method,
			QueueNS:    queued.Nanoseconds(),
			SojournNS:  time.Since(entry).Nanoseconds(),
			StatusCode: overflow,
			Rejected:   true,
		})
		return
	}
	if err != nil {
		s.truth.append(s.cancelledRecord("http", r.Method, entry, queued)) // client went away while queued
		return
	}
	serviceNS, ok := s.serve(r.Context(), lim)
	if !ok {
		s.truth.append(s.cancelledRecord("http", r.Method, entry, queued))
		return
	}

	if s.script.shouldError() {
		http.Error(w, "scripted error", http.StatusInternalServerError)
		s.truth.append(TruthRecord{
			Transport:     "http",
			Method:        r.Method,
			ServiceTimeNS: serviceNS,
			QueueNS:       queued.Nanoseconds(),
			SojournNS:     time.Since(entry).Nanoseconds(),
			StatusCode:    500,
		})
		return
	}

	var body []byte
	if r.Method == http.MethodPost {
		body, _ = io.ReadAll(io.LimitReader(r.Body, 1<<20))
	} else {
		body = []byte(r.URL.Query().Get("body"))
	}

	sb := s.script.slowBody()
	if sb.Enabled && sb.BodyBytes > 0 && len(body) == 0 {
		body = make([]byte, sb.BodyBytes)
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	if sb.Enabled && sb.BytesPerSec > 0 {
		flusher, ok := w.(http.Flusher)
		chunk := 512
		delay := time.Duration(float64(chunk) / float64(sb.BytesPerSec) * float64(time.Second))
		for i := 0; i < len(body); i += chunk {
			end := min(i+chunk, len(body))
			_, _ = w.Write(body[i:end])
			if ok {
				flusher.Flush()
			}
			if end < len(body) && delay > 0 {
				time.Sleep(delay)
			}
		}
	} else {
		_, _ = w.Write(body)
	}

	s.truth.append(TruthRecord{
		Transport:     "http",
		Method:        r.Method,
		ServiceTimeNS: serviceNS,
		QueueNS:       queued.Nanoseconds(),
		SojournNS:     time.Since(entry).Nanoseconds(),
		StatusCode:    200,
	})
}

// cancelledRecord is the truth record of a request whose client went away
// before it was answered.
func (s *Server) cancelledRecord(transport, method string, entry time.Time, queued time.Duration) TruthRecord {
	rec := TruthRecord{
		Transport: transport,
		Method:    method,
		QueueNS:   queued.Nanoseconds(),
		SojournNS: time.Since(entry).Nanoseconds(),
		Cancelled: true,
	}
	if transport == "grpc" {
		rec.GRPCCode = codes.Canceled.String()
	}
	return rec
}

// serve runs the scripted work (a stall, then the service time) while
// holding the slot lim handed out, and releases it. It returns the service
// time and false when ctx ended first.
func (s *Server) serve(ctx context.Context, lim *admission.Limiter) (int64, bool) {
	defer lim.Release()
	start := time.Now()
	s.script.waitStall(ctx)
	if d := s.script.sampleServiceTime(); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return 0, false
		case <-t.C:
		}
	}
	return time.Since(start).Nanoseconds(), true
}

// Start listens and serves HTTP, and gRPC when GRPCAddr is set, until ctx
// is canceled. HTTPAddr and GRPCAddr are updated to the bound addresses.
func (s *Server) Start(ctx context.Context) error {
	s.httpSrv = &http.Server{Addr: s.HTTPAddr, Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	httpLn, err := net.Listen("tcp", s.HTTPAddr)
	if err != nil {
		return err
	}
	// Report the bound address, so ":0" can be used.
	s.HTTPAddr = httpLn.Addr().String()
	if s.GRPCAddr != "" {
		ln, err := net.Listen("tcp", s.GRPCAddr)
		if err != nil {
			_ = httpLn.Close()
			return err
		}
		s.GRPCAddr = ln.Addr().String()
		s.grpcSrv = s.newGRPCServer()
		s.wg.Go(func() { _ = s.grpcSrv.Serve(ln) })
	}

	s.wg.Go(func() { _ = s.httpSrv.Serve(httpLn) })

	s.wg.Go(func() {
		select {
		case <-ctx.Done():
			s.stop()
		case <-s.done:
		}
	})

	return nil
}

// stop shuts the HTTP server down, waiting up to 5s for requests in flight,
// and stops the gRPC server.
func (s *Server) stop() {
	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.httpSrv.Shutdown(shCtx)
	if s.grpcSrv != nil {
		s.grpcSrv.Stop()
	}
}

// Close shuts down and flushes truth log.
func (s *Server) Close() error {
	s.closeOnce.Do(func() { close(s.done) })
	if s.httpSrv != nil {
		s.stop()
	}
	s.wg.Wait()
	return s.truth.close()
}

// BaseURL returns the HTTP base URL.
func (s *Server) BaseURL() string {
	return "http://" + s.HTTPAddr
}
