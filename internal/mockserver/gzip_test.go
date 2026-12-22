package mockserver

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"testing"
)

// A client that accepts gzip gets large answers compressed; bytes_out
// counts the wire bytes and outUncompressed the plain ones.
func TestGzipAnswers(t *testing.T) {
	s := start(t, Config{
		HTTP:      &HTTPConn{Gzip: &Gzip{MinBytes: 1024, Level: 5}},
		Payload:   &Payload{DescriptionMedian: 180, DescriptionP99: 2500},
		Endpoints: map[string]Endpoint{EPProducts: {Latency: fixedMS(0)}, EPProduct: {Latency: fixedMS(0)}},
	})
	c := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	fetch := func(path string, gz bool) (wire, plain []byte, enc string) {
		req, _ := http.NewRequest(http.MethodGet, "http://"+s.HTTPAddr+path, nil)
		if gz {
			req.Header.Set("Accept-Encoding", "gzip, deflate")
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		wire, _ = io.ReadAll(resp.Body)
		enc = resp.Header.Get("Content-Encoding")
		plain = wire
		if enc == "gzip" {
			zr, err := gzip.NewReader(bytes.NewReader(wire))
			if err != nil {
				t.Fatal(err)
			}
			plain, _ = io.ReadAll(zr)
		}
		return wire, plain, enc
	}
	_, want, enc := fetch("/api/products?page=2", false)
	if enc != "" {
		t.Fatalf("compressed without Accept-Encoding: %q", enc)
	}
	var wireTotal, plainTotal int
	for range 2 { // the second answer comes from the cache
		wire, plain, enc := fetch("/api/products?page=2", true)
		if enc != "gzip" || string(plain) != string(want) || len(wire) >= len(plain) {
			t.Fatalf("enc %q wire %d plain %d", enc, len(wire), len(plain))
		}
		wireTotal += len(wire)
		plainTotal += len(plain)
	}
	if _, _, enc := fetch("/api/products/3", true); enc != "" {
		t.Fatalf("a body under minBytes was compressed (%q)", enc)
	}
	ep := s.Snapshot().Endpoints[EPProducts]
	if ep.Compressed != 2 || ep.BytesOut != int64(len(want)+wireTotal) || ep.OutUncompressed != int64(len(want)+plainTotal) {
		t.Fatalf("products %+v (want wire %d plain %d)", ep, len(want)+wireTotal, len(want)+plainTotal)
	}
	if p := s.Snapshot().Endpoints[EPProduct]; p.Compressed != 0 || p.OutUncompressed != 0 {
		t.Fatalf("product %+v", p)
	}
}

func TestAcceptsGzip(t *testing.T) {
	for h, want := range map[string]bool{"": false, "gzip": true, "br, GZIP;q=0.5": true, "gzip;q=0": false, "deflate": false, "x-gzip": false} {
		r, _ := http.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Accept-Encoding", h)
		if got := acceptsGzip(r); got != want {
			t.Errorf("%q: %v", h, got)
		}
	}
}
