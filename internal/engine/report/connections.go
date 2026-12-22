package report

import (
	"html"
	"html/template"
)

// connRow is what one adapter did to get its connections, from the run's
// <adapter>.connections_opened, .tls_* and .dials_abandoned counters
// (internal/adapters/connobs).
type connRow struct {
	Adapter                                                    string
	Opened, Handshakes, Resumed, Failed, Unfinished, Abandoned uint64
}

// connAdapters are the adapters that count connections, in report order.
var connAdapters = []string{"http", "grpc", "grpcstream", "websocket"}

// connRows are the adapters that opened (or gave up) a connection.
// Evidence without the counters (older runs) has none.
func connRows(c map[string]uint64) []connRow {
	var out []connRow
	for _, a := range connAdapters {
		r := connRow{
			Adapter:    a,
			Opened:     c[a+".connections_opened"],
			Handshakes: c[a+".tls_handshakes"],
			Resumed:    c[a+".tls_resumed"],
			Failed:     c[a+".tls_failed"],
			Abandoned:  c[a+".dials_abandoned"],
		}
		// Begun, neither completed nor failed. Evidence without the start
		// counter has none.
		if s, done := c[a+".tls_started"], r.Handshakes+r.Failed; s > done {
			r.Unfinished = s - done
		}
		if r.Opened+r.Handshakes+r.Failed+r.Abandoned > 0 {
			out = append(out, r)
		}
	}
	return out
}

func connTable(c map[string]uint64) table {
	t := table{ID: "connection-counts", Cols: []col{
		{Label: "Adapter", Left: true},
		{Label: "Opened", Title: "TCP connections established, used by a request or not"},
		{Label: "TLS handshakes", Title: "handshakes completed, resumed ones included"},
		{Label: "Resumed", Title: "handshakes that resumed an earlier TLS session"},
		{Label: "TLS failed", Title: "handshakes that failed or timed out"},
		{Label: "TLS unfinished", Title: "handshakes the target had not finished when the run ended, or given up with their request"},
		{Label: "Dials abandoned", Title: "dials given up before connecting: the request took a connection another one freed, or ended"},
	}}
	for _, r := range connRows(c) {
		row := row{Cells: []cell{{HTML: template.HTML(`<span class="mono">` + html.EscapeString(r.Adapter) + `</span>`), Sort: r.Adapter, Left: true}}}
		for _, n := range []uint64{r.Opened, r.Handshakes, r.Resumed, r.Failed, r.Unfinished, r.Abandoned} {
			row.Cells = append(row.Cells, numCell(fmtCount(n), float64(n), ""))
		}
		t.Rows = append(t.Rows, row)
	}
	return t
}
