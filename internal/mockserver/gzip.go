package mockserver

import (
	"bytes"
	"compress/gzip"
	"errors"
	"hash/maphash"
	"net/http"
	"strings"
	"sync"
)

// Gzip compresses the shop's JSON answers for a client that accepts gzip,
// as a production API behind a proxy does.
type Gzip struct {
	// MinBytes is the smallest body compressed (default 0: every one).
	MinBytes int `json:"minBytes,omitempty" yaml:"minBytes,omitempty"`
	// Level is the gzip level, 1 (fastest) to 9 (default 5).
	Level int `json:"level,omitempty" yaml:"level,omitempty"`
}

func (g *Gzip) validate() error {
	if g == nil {
		return nil
	}
	if g.MinBytes < 0 || g.Level < 0 || g.Level > 9 {
		return errors.New("gzip: minBytes must not be negative and level must be within 1..9")
	}
	return nil
}

// gzipCacheSize bounds the cached compressed pages.
const gzipCacheSize = 4096

// gzipper compresses answers. Product pages and products are a pure
// function of the seed and the request, so their compressed bytes are
// cached (keyed by a hash and the length of the plain body), keeping the
// server's compression CPU out of a measurement.
type gzipper struct {
	min   int
	pool  sync.Pool
	seed  maphash.Seed
	mu    sync.RWMutex
	cache map[uint64]gzEntry
}

type gzEntry struct {
	n  int
	gz []byte
}

func newGzipper(c *HTTPConn) *gzipper {
	if c == nil || c.Gzip == nil {
		return nil
	}
	level := c.Gzip.Level
	if level == 0 {
		level = 5
	}
	g := &gzipper{min: c.Gzip.MinBytes, seed: maphash.MakeSeed(), cache: make(map[uint64]gzEntry)}
	g.pool.New = func() any {
		w, _ := gzip.NewWriterLevel(nil, level)
		return w
	}
	return g
}

// acceptsGzip reports whether the request takes a gzip answer.
func acceptsGzip(r *http.Request) bool {
	for part := range strings.SplitSeq(r.Header.Get("Accept-Encoding"), ",") {
		name, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		if !strings.EqualFold(strings.TrimSpace(name), "gzip") {
			continue
		}
		q := strings.ReplaceAll(strings.TrimSpace(params), " ", "")
		return q != "q=0" && q != "q=0.0" && q != "q=0.00" && q != "q=0.000"
	}
	return false
}

func (g *gzipper) compress(raw []byte) []byte {
	var buf bytes.Buffer
	buf.Grow(len(raw)/3 + 64)
	w := g.pool.Get().(*gzip.Writer)
	w.Reset(&buf)
	_, _ = w.Write(raw)
	_ = w.Close()
	g.pool.Put(w)
	return buf.Bytes()
}

// body is raw compressed, from the cache when cache is set.
func (g *gzipper) body(raw []byte, cache bool) []byte {
	if !cache {
		return g.compress(raw)
	}
	k := maphash.Bytes(g.seed, raw)
	g.mu.RLock()
	e, ok := g.cache[k]
	g.mu.RUnlock()
	if ok && e.n == len(raw) {
		return e.gz
	}
	gz := g.compress(raw)
	g.mu.Lock()
	if len(g.cache) >= gzipCacheSize {
		clear(g.cache)
	}
	g.cache[k] = gzEntry{n: len(raw), gz: gz}
	g.mu.Unlock()
	return gz
}
