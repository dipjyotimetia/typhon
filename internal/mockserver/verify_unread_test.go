package mockserver

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// verify allows the server as many fewer messages as the run wrote to
// streams that ended without a reply, less the ones the server read and
// did not answer, in that direction only.
func TestCompareUnreadMessages(t *testing.T) {
	off := false
	row := func(perOp int, clientCount, clientErrs, unconfirmed, cut uint64, srv EndpointSnapshot) Row {
		sum := ClientSummary{
			Metrics:  map[string]clientMetric{"g.talk.latency_nano": {Count: int64(clientCount), Errors: int64(clientErrs)}},
			Counters: map[string]uint64{"messages.g.talk.sent": clientCount, "messages.g.talk.unconfirmed": unconfirmed, "cut_off.g.talk.uncounted": cut},
		}
		return Compare(sum, Snapshot{Endpoints: map[string]EndpointSnapshot{EPGRPCTalk: srv}},
			[]Mapping{{Endpoint: EPGRPCTalk, Steps: []string{"g.talk"}, PerOp: perOp, Latency: &off}}, DefaultTolerance)[0]
	}
	for _, tc := range []struct {
		name        string
		unconfirmed uint64
		cut         uint64
		srv         EndpointSnapshot
		ok, noted   bool
	}{
		// The round-3 mixed run: 14 failed streams, 6 of them on a status
		// the server recorded, 1 frame unread.
		{"the campaign's row", 7, 0, EndpointSnapshot{Count: 17908, Errors: 14, Unanswered: new(int64(6))}, true, true},
		{"equal counts", 7, 0, EndpointSnapshot{Count: 17909, Errors: 14, Unanswered: new(int64(7))}, true, false},
		{"one more missing", 7, 0, EndpointSnapshot{Count: 17907, Errors: 14, Unanswered: new(int64(6))}, false, false},
		{"all unconfirmed ones were read", 7, 0, EndpointSnapshot{Count: 17908, Errors: 14, Unanswered: new(int64(7))}, false, false},
		{"none unconfirmed", 0, 0, EndpointSnapshot{Count: 17908, Errors: 14, Unanswered: new(int64(0))}, false, false},
		{"the server has more", 7, 0, EndpointSnapshot{Count: 17910, Errors: 14, Unanswered: new(int64(6))}, false, false},
		{"with one cut off too", 7, 1, EndpointSnapshot{Count: 17907, Errors: 14, Unanswered: new(int64(6))}, true, true},
		{"one more than both", 7, 1, EndpointSnapshot{Count: 17906, Errors: 14, Unanswered: new(int64(6))}, false, false},
	} {
		r := row(3, 17909, 14, tc.unconfirmed, tc.cut, tc.srv)
		if r.OK() != tc.ok || strings.Contains(r.Note, "before the server is known to have read them") != tc.noted {
			t.Errorf("%s: ok %v, note %q, problems %v", tc.name, r.OK(), r.Note, r.Problems)
		}
	}
	// One request per op (ws.message): the unread one is the client's
	// error alone.
	for _, tc := range []struct {
		name       string
		count, err int64
		ok         bool
	}{
		{"its error is the client's", 99, 2, true},
		{"the server has its error too", 99, 3, false},
		{"another error is missing", 99, 1, false},
		{"a second request is missing", 98, 1, false},
		{"as many requests, one error fewer", 100, 2, false},
	} {
		if r := row(1, 100, 3, 1, 0, EndpointSnapshot{Count: tc.count, Errors: tc.err, Unanswered: new(int64(0))}); r.OK() != tc.ok {
			t.Errorf("%s: ok %v, note %q, problems %v", tc.name, r.OK(), r.Note, r.Problems)
		}
	}
}

// Unread messages explain missing errors only as far as they explain
// missing requests: the server read the others, and answered them.
func TestUnreadMessagesDoNotExcuseAnsweredErrors(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		unconfirmed, srvCount, srvErr int64
		ok                            bool
	}{
		{"the client reports 3 errors the server did not make", 3, 100, 0, false},
		{"one request missing, three errors", 3, 99, 0, false},
		{"one request missing, with its error", 3, 99, 2, true},
		{"three requests missing, with theirs", 3, 97, 0, true},
	} {
		off := false
		sum := ClientSummary{
			Metrics:  map[string]clientMetric{"s.ack.latency_nano": {Count: 100, Errors: 3}},
			Counters: map[string]uint64{"messages.s.ack.unconfirmed": uint64(tc.unconfirmed)},
		}
		snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPWSMessage: {Count: tc.srvCount, Errors: tc.srvErr, Unanswered: new(int64(0))}}}
		if r := Compare(sum, snap, []Mapping{{Endpoint: EPWSMessage, Steps: []string{"s.ack"}, Latency: &off}}, DefaultTolerance)[0]; r.OK() != tc.ok {
			t.Errorf("%s: ok %v, note %q, problems %v", tc.name, r.OK(), r.Note, r.Problems)
		}
	}
}

// Without the server's count of the messages it read and did not answer,
// or on an endpoint that keeps none, nothing says an unconfirmed message
// went unread: the difference is a mismatch.
func TestUnreadNeedsTheServersUnanswered(t *testing.T) {
	off := false
	for _, tc := range []struct {
		ep         string
		unanswered *int64
		ok         bool
	}{
		{EPGRPCTalk, new(int64(0)), true},
		{EPWSMessage, new(int64(0)), true},
		{EPGRPCTalk, nil, false},
		{EPWSMessage, nil, false},
		{EPGRPCFeed, nil, false},
		{EPGRPCFeed, new(int64(0)), false},
	} {
		sum := ClientSummary{
			Metrics:  map[string]clientMetric{"s.a.latency_nano": {Count: 100, Errors: 1}},
			Counters: map[string]uint64{"messages.s.a.unconfirmed": 1},
		}
		snap := Snapshot{Endpoints: map[string]EndpointSnapshot{tc.ep: {Count: 99, Unanswered: tc.unanswered}}}
		if r := Compare(sum, snap, []Mapping{{Endpoint: tc.ep, Steps: []string{"s.a"}, Latency: &off}}, DefaultTolerance)[0]; r.OK() != tc.ok {
			t.Errorf("%s with unanswered %v: ok %v, problems %v", tc.ep, tc.unanswered != nil, r.OK(), r.Problems)
		}
	}
}

// The two stream endpoints always say how many messages went unanswered,
// none included; the others never do.
func TestStatsAlwaysWriteUnanswered(t *testing.T) {
	st := newStats()
	for _, ep := range []string{EPGRPCTalk, EPWSMessage, EPGRPCFeed, EPCart} {
		st.Record(ep, time.Millisecond, false, 0, 0)
		raw, err := json.Marshal(st.Snapshot().Endpoints[ep])
		if err != nil {
			t.Fatal(err)
		}
		if got, want := strings.Contains(string(raw), `"unanswered":0`), ep == EPGRPCTalk || ep == EPWSMessage; got != want {
			t.Errorf("%s: %s", ep, raw)
		}
	}
}
