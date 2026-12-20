package refserver

import (
	"bufio"
	"encoding/json"
	"os"
	"sync"
	"time"
)

// TruthRecord is one ground-truth service-time sample.
type TruthRecord struct {
	// Seq numbers records from 1 in the order they were appended. It keeps
	// growing when the ring wraps, so a caller can take "every record after
	// seq X" from two queries.
	Seq       uint64    `json:"seq"`
	WallTime  time.Time `json:"wall_time"`
	Transport string    `json:"transport"`
	Method    string    `json:"method,omitempty"`
	// ServiceTimeNS is the scripted work: from the moment the request holds
	// a worker slot (when concurrency is set) to the end of the scripted
	// sleep. Queueing for a slot is not in it.
	ServiceTimeNS int64 `json:"service_time_ns"`
	// QueueNS is how long the request waited for a worker slot (0 when
	// concurrency is not set).
	QueueNS int64 `json:"queue_ns,omitempty"`
	// SojournNS is handler entry to the response written: queueing,
	// service and writing the body.
	SojournNS  int64  `json:"sojourn_ns,omitempty"`
	StatusCode int    `json:"status_code,omitempty"`
	GRPCCode   string `json:"grpc_code,omitempty"`
	RequestID  string `json:"request_id,omitempty"`
	// Rejected marks a request turned away because every worker was busy
	// and the queue was full (or its wait timed out). It was never served:
	// ServiceTimeNS is 0, so leave it out of service-time percentiles
	// (its QueueNS and SojournNS are real).
	Rejected bool `json:"rejected,omitempty"`
	// Cancelled marks a request whose client went away while it waited
	// for a worker slot or was served: no answer was written. Like a
	// rejected one it is not a service-time sample (ServiceTimeNS is 0);
	// it is recorded so the server's count agrees with the client's.
	Cancelled bool `json:"cancelled,omitempty"`
}

// truthFlushEvery bounds how stale the --truth-log file may be while the
// server runs: records are buffered and written at least this often.
const truthFlushEvery = 100 * time.Millisecond

// truthLog keeps the newest records in a fixed ring (head is the next slot
// to write) and appends every record to an optional JSONL file through a
// buffer.
type truthLog struct {
	mu   sync.Mutex
	ring []TruthRecord
	head int
	n    int
	seq  uint64
	path string

	file  *os.File
	buf   *bufio.Writer
	enc   *json.Encoder
	dirty bool
	stop  chan struct{}
	done  chan struct{}
}

func newTruthLog(path string, ringCap int) (*truthLog, error) {
	if ringCap < 1 {
		ringCap = 1
	}
	t := &truthLog{path: path, ring: make([]TruthRecord, ringCap)}
	if path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		t.file = f
		t.buf = bufio.NewWriterSize(f, 64<<10)
		t.enc = json.NewEncoder(t.buf)
		t.stop = make(chan struct{})
		t.done = make(chan struct{})
		go t.flushLoop(t.stop)
	}
	return t, nil
}

// flushLoop writes buffered records to the file every truthFlushEvery, so
// a reader of the file during a run sees data.
func (t *truthLog) flushLoop(stop <-chan struct{}) {
	defer close(t.done)
	tk := time.NewTicker(truthFlushEvery)
	defer tk.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tk.C:
			t.mu.Lock()
			t.flushLocked()
			t.mu.Unlock()
		}
	}
}

func (t *truthLog) flushLocked() {
	if t.buf != nil && t.dirty {
		_ = t.buf.Flush()
		t.dirty = false
	}
}

func (t *truthLog) append(rec TruthRecord) {
	if rec.WallTime.IsZero() {
		rec.WallTime = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.seq++
	rec.Seq = t.seq
	t.ring[t.head] = rec
	t.head = (t.head + 1) % len(t.ring)
	if t.n < len(t.ring) {
		t.n++
	}
	if t.enc != nil {
		_ = t.enc.Encode(rec)
		t.dirty = true
	}
}

// query returns the newest limit records (all when limit <= 0), oldest
// first. It also flushes the file, so the file holds at least what the
// caller sees.
func (t *truthLog) query(limit int) []TruthRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.flushLocked()
	if limit <= 0 || limit > t.n {
		limit = t.n
	}
	out := make([]TruthRecord, limit)
	start := (t.head - limit + len(t.ring)) % len(t.ring)
	k := copy(out, t.ring[start:min(start+limit, len(t.ring))])
	copy(out[k:], t.ring[:limit-k])
	return out
}

func (t *truthLog) close() error {
	if t.file == nil {
		return nil
	}
	t.mu.Lock()
	stop := t.stop
	t.stop = nil
	t.mu.Unlock()
	if stop == nil {
		return nil // already closed
	}
	close(stop)
	<-t.done
	t.mu.Lock()
	defer t.mu.Unlock()
	err := t.buf.Flush()
	if cerr := t.file.Close(); err == nil {
		err = cerr
	}
	t.enc = nil
	return err
}
