package controller

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/logging"
)

// Files of a resumable strict execution (see ADR-026).
const (
	// aliveFile is rewritten every aliveEvery while the run is under way,
	// so a controller that resumes it knows when its predecessor was last
	// up: the start of the outage.
	aliveFile   = "controller-alive.json"
	aliveSchema = "typhon.execution.alive/v1"
	// resumeSuffix names resume-NNN.json, one per controller that resumed
	// the execution, create-once.
	resumePrefix = "resume-"
	resumeSchema = "typhon.execution.resume/v1"
	aliveEvery   = 2 * time.Second
	// reconnectGrace is how long past the lease TTL a resumed controller
	// waits for each journaled worker to reconnect before its slot counts
	// as lost.
	reconnectGrace = 10 * time.Second
)

// aliveRecord is controller-alive.json.
type aliveRecord struct {
	Schema      string `json:"schema"`
	ExecutionID string `json:"execution_id"`
	// EvidenceID names a resumable legacy run (ADR-032); empty for a
	// strict execution.
	EvidenceID string `json:"evidence_id,omitempty"`
	UnixNano   int64  `json:"unix_nano"`
}

// resumeRecord is resume-NNN.json: one controller outage.
type resumeRecord struct {
	Schema      string `json:"schema"`
	ExecutionID string `json:"execution_id"`
	// EvidenceID names a resumable legacy run (ADR-032); empty for a
	// strict execution.
	EvidenceID        string `json:"evidence_id,omitempty"`
	Number            int    `json:"number"`
	LastAliveUnixNano int64  `json:"last_alive_unix_nano"`
	ResumedUnixNano   int64  `json:"resumed_unix_nano"`
	OutageNano        int64  `json:"outage_nano"`
}

// journal is what a resumed controller reads back from the execution
// directory (or a legacy run's journal) before it serves.
type journal struct {
	// roster is the started roster and startAt the shared start instant
	// (Unix nanoseconds).
	roster  []startSlot
	startAt int64
	// receipts are a strict execution's committed receipts by slot;
	// bundles the stored bundles (strict or legacy) by slot.
	receipts map[int]*uploadReceipt
	bundles  map[int]storedEvidence
	outages  []resumeRecord
	alive    int64
	// seal is the fleet seal of a strict quorum (ADR-031); nil otherwise.
	seal *fleetSeal
	// legacy is a resumable legacy run's start record; nil for a strict
	// execution.
	legacy *journalStart
	// state is run-state.json (zero when there is none).
	state runStateRecord
}

// admittedMinWorkers is the min_workers an admission record of this run
// carries: the quorum for a strict quorum, zero otherwise.
func (m *Manager) admittedMinWorkers() int {
	if m.sealMode() {
		return m.minWorkers
	}
	return 0
}

// resumable reports whether Open should resume the execution instead of
// admitting it: resume is on and the execution was admitted here before.
func (m *Manager) resumable() bool {
	if !m.resume || m.execID == "" || m.dir == "" {
		return false
	}
	_, err := os.Stat(filepath.Join(m.execDir(), admissionFile))
	return err == nil
}

// loadJournal reads and checks a strict execution's journal for resume:
// the admission must be this plan, data, build, slot count, hard end and
// tolerance; the start intent must name its start instant; each committed
// receipt must match its bundle on disk and the prepared roster. An
// execution with a final.json is finished, and one that never wrote a
// start intent never started: neither resumes.
func (m *Manager) loadJournal(sum [32]byte, hard time.Duration) (*journal, error) {
	dir := m.execDir()
	var adm admissionRecord
	if err := readJSON(filepath.Join(dir, admissionFile), &adm); err != nil {
		return nil, fmt.Errorf("controller: resume %s: admission: %w", m.execID, err)
	}
	switch {
	case adm.Schema != admissionSchema || adm.ExecutionID != m.execID:
		return nil, fmt.Errorf("controller: resume %s: admission record is not this execution's", m.execID)
	case adm.PlanDigest != hex.EncodeToString(sum[:]):
		return nil, fmt.Errorf("controller: resume %s: the plan differs from the admitted plan", m.execID)
	case adm.DataDigest != hex.EncodeToString(m.dataDigest):
		return nil, fmt.Errorf("controller: resume %s: the data files differ from the admitted data", m.execID)
	case adm.EngineVersion != m.engineVersion:
		// Fail closed, as for a resumable legacy run: empty matches only
		// empty.
		return nil, fmt.Errorf("controller: resume %s: admitted with build %q, this is %q", m.execID, adm.EngineVersion, m.engineVersion)
	case adm.Slots != m.expected || adm.HardEndNano != int64(hard) || adm.MaxLostShare != m.maxLost:
		return nil, fmt.Errorf("controller: resume %s: worker count, hard end or --max-lost-share differ from the admission", m.execID)
	case adm.MinWorkers != m.admittedMinWorkers():
		return nil, fmt.Errorf("controller: resume %s: --min-workers differs from the admission (%d)", m.execID, adm.MinWorkers)
	case adm.SecretCheck != "" && adm.SecretCheck != SecretCheck(m.secret):
		// Admissions of older builds have no check value.
		return nil, fmt.Errorf("controller: resume %s: the auth secret differs from the one the execution was admitted with; resume with the same --secret", m.execID)
	}
	if _, err := os.Stat(filepath.Join(dir, finalManifestFile)); err == nil {
		return nil, fmt.Errorf("controller: execution %s already committed its result; collect it", m.execID)
	}
	j := &journal{receipts: map[int]*uploadReceipt{}, bundles: map[int]storedEvidence{}}
	if err := m.loadRunState(dir, j); err != nil {
		return nil, fmt.Errorf("controller: resume %s: %w; collect it", m.execID, err)
	}
	var intent startIntent
	if err := readJSON(filepath.Join(dir, startIntentFile), &intent); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("controller: execution %s was admitted but never started; collect it (a setup failure) and submit a new execution", m.execID)
		}
		return nil, fmt.Errorf("controller: resume %s: start intent: %w", m.execID, err)
	}
	slots := adm.Slots
	if sealedQuorum(&adm) {
		// A strict quorum started with the sealed fleet: resume exactly it.
		var seal fleetSeal
		if err := readJSON(filepath.Join(dir, fleetSealFile), &seal); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, fmt.Errorf("controller: resume %s: admitted with --min-workers but has no fleet seal; collect it instead", m.execID)
			}
			return nil, fmt.Errorf("controller: resume %s: fleet seal: %w", m.execID, err)
		}
		if err := checkSealRecord(&seal, &adm); err != nil {
			return nil, fmt.Errorf("controller: resume %s: %w", m.execID, err)
		}
		if !slices.Equal(seal.Roster, intent.PreparedRoster) {
			return nil, fmt.Errorf("controller: resume %s: the start intent's roster is not the sealed fleet; collect it instead", m.execID)
		}
		j.seal = &seal
		slots = seal.SealedSlots
	}
	if intent.Schema != intentSchema || intent.ExecutionID != m.execID || intent.ScheduledStartUnixNano <= 0 || len(intent.PreparedRoster) != slots {
		return nil, fmt.Errorf("controller: resume %s: the start intent has no start instant or no complete roster (written by an older build?); collect it instead", m.execID)
	}
	j.roster = intent.PreparedRoster
	j.startAt = intent.ScheduledStartUnixNano
	for i, slot := range intent.PreparedRoster {
		var rec uploadReceipt
		path := filepath.Join(dir, "workers", slotName(i)+receiptSuffix)
		if err := readJSON(path, &rec); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("controller: resume %s: receipt of slot %d: %w", m.execID, i, err)
		}
		if rec.Schema != receiptSchema || rec.Slot != i || rec.WorkerID != slot.WorkerID || rec.Fence != slot.Fence {
			return nil, fmt.Errorf("controller: resume %s: receipt of slot %d disagrees with the roster", m.execID, i)
		}
		bundle := filepath.Join(dir, "workers", slotName(i)+bundleSuffix)
		body, err := os.ReadFile(bundle)
		if err != nil {
			return nil, fmt.Errorf("controller: resume %s: bundle of slot %d: %w", m.execID, i, err)
		}
		got := sha256.Sum256(body)
		if hex.EncodeToString(got[:]) != rec.SHA256 || int64(len(body)) != rec.Size {
			return nil, fmt.Errorf("controller: resume %s: bundle of slot %d does not match its receipt", m.execID, i)
		}
		ev, err := inspectBundleLimits(body, m.bundleLimits)
		if err != nil {
			return nil, fmt.Errorf("controller: resume %s: bundle of slot %d: %w", m.execID, i, err)
		}
		ev.bundle = bundle
		j.receipts[i] = &rec
		j.bundles[i] = ev
	}
	j.alive = intent.WrittenUnixNano
	if err := m.loadOutages(dir, m.execID, "", j); err != nil {
		return nil, err
	}
	return j, nil
}

// rehydrateLocked puts a journaled run back in memory after Open set up
// the plan: the shared start, the roster with its fences as live leases
// that the workers renew when their sessions reconnect, the committed
// uploads and the journaled run state. It journals this outage and moves
// the run to running, or to paused or finalizing as the journal says
// (Tick moves it on to finalizing past the hard end). The state version
// jumps past anything the earlier controller sent, so workers take this
// controller's commands as newer. The caller holds m.mu.
func (m *Manager) rehydrateLocked(j *journal) error {
	now := m.now()
	name := cmp.Or(m.execID, m.evidenceID)
	if j.seal != nil {
		// Open already set the expected count and bindings for the sealed
		// fleet.
		seal := *j.seal
		seal.Roster = slices.Clone(j.seal.Roster)
		m.sealed = &seal
		m.sealPublished = true
		m.rebound = seal.SealedSlots < m.planned
	}
	if st := j.legacy; st != nil {
		// Open already set the expected count and bindings for the
		// started fleet.
		m.rebound = st.StartedWorkers < m.planned
		m.fleetVersion = st.FleetEngineVersion
		if st.FleetDataDigest != "" {
			d, err := hex.DecodeString(st.FleetDataDigest)
			if err != nil {
				return fmt.Errorf("controller: resume %s: fleet data digest: %w", name, err)
			}
			m.fleetData = d
		}
	}
	m.startAt = time.Unix(0, j.startAt)
	m.resumedAt = now
	exp := now.Add(m.leaseTTL + reconnectGrace)
	for i, slot := range j.roster {
		b, ok := m.slotBindingLocked(i)
		if !ok {
			return fmt.Errorf("controller: resume %s: no binding for slot %d", name, i)
		}
		w := &workerState{id: slot.WorkerID, slot: i, inbox: newFrameQueue(inboxDepth), token: slot.Fence, preparedFence: slot.Fence, expiry: exp}
		w.bind(b)
		m.workers[w.id] = w
		m.bySubject[w.id] = w.id
		m.slots[i].holder = w.id
		key := shardKey{run: m.runID, scenario: w.scenario, shard: w.shard}
		m.fence[key] = max(m.fence[key], slot.Fence)
		m.leases[w.id] = &lease{runID: m.runID, workerID: w.id, scenario: w.scenario, shard: w.shard, count: w.count, token: slot.Fence, expiry: exp, ttl: m.leaseTTL, state: leaseActive}
		if rec := j.receipts[i]; rec != nil {
			if m.receipts == nil {
				m.receipts = map[int]*uploadReceipt{}
			}
			m.receipts[i] = rec
		}
		if ev, ok := j.bundles[i]; ok {
			m.bundles[w.id] = ev
			m.slots[i].uploaded = true
		}
	}
	rec := resumeRecord{
		Schema: resumeSchema, ExecutionID: m.execID, Number: len(j.outages) + 1,
		LastAliveUnixNano: j.alive, ResumedUnixNano: now.UnixNano(), OutageNano: max(now.UnixNano()-j.alive, 0),
	}
	if m.execID == "" {
		rec.EvidenceID = m.evidenceID
	}
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	if err := publishFile(m.journalDir(), fmt.Sprintf("%s%03d.json", resumePrefix, rec.Number), raw); err != nil {
		return fmt.Errorf("controller: resume %s: journal the outage: %w", name, err)
	}
	m.outages = append(append([]resumeRecord(nil), j.outages...), rec)
	st := j.state
	m.stateMu.Lock()
	m.journaled = st
	m.stateMu.Unlock()
	m.wasPaused = st.WasPaused || st.Paused
	m.interrupted = st.Interrupted
	m.workerLost = st.WorkerLost
	switch {
	case st.Interrupted || st.WorkerLost:
		// The load was already stopped; every heartbeat ack repeats Stop
		// and the run waits for the uploads.
		m.phase = PhaseFinalizing
	case st.Paused:
		m.phase = PhasePaused
	default:
		m.phase = PhaseRunning
	}
	m.stateVersion = uint64(rec.Number) << 32
	m.lastAlive = now
	m.eventLocked(slog.LevelWarn, evRunRehydrated, "controller resumed the run from its journal",
		slog.Int("resume", rec.Number),
		slog.Time("scheduled_start", m.startAt),
		slog.Time("last_alive", time.Unix(0, j.alive)),
		logging.Millis("outage_ms", time.Duration(rec.OutageNano)),
		slog.Int("committed_slots", len(j.bundles)),
		slog.String("phase", string(m.phase)),
	)
	return nil
}

// journalAlive rewrites controller-alive.json at most every aliveEvery
// while a resumable run is under way. A failed write is logged; the next
// resume then measures its outage from an earlier time, which only
// overstates it.
func (m *Manager) journalAlive(now time.Time) {
	m.mu.Lock()
	dir := m.journalDir()
	due := dir != "" && !m.startAt.IsZero() && now.Sub(m.lastAlive) >= aliveEvery &&
		(m.phase == PhaseRunning || m.phase == PhasePaused || m.phase == PhaseFinalizing)
	if due {
		m.lastAlive = now
	}
	rec := aliveRecord{Schema: aliveSchema, ExecutionID: m.execID, UnixNano: now.UnixNano()}
	if m.execID == "" {
		rec.EvidenceID = m.evidenceID
	}
	m.unlock()
	if !due {
		return
	}
	raw, err := json.Marshal(rec)
	if err == nil {
		err = replaceFile(dir, aliveFile, raw)
	}
	if err != nil {
		m.event(slog.LevelWarn, evRunRehydrated, "could not journal controller liveness", slog.String("error", err.Error()))
	}
}

// replaceFile writes name in dir through a temporary file and a rename.
func replaceFile(dir, name string, raw []byte) error {
	f, err := os.CreateTemp(dir, stagePrefix+name+"-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, filepath.Join(dir, name))
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

func readJSON(path string, v any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(raw) > maxControlRecord {
		return fmt.Errorf("%s is over the record limit", filepath.Base(path))
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	return dec.Decode(v)
}

// outageValidity records the controller outages of a resumed execution.
// A gap in the live view is fine: the workers kept their load and their
// evidence, and a slot whose evidence did not arrive is judged as missing
// like any other. The record fails only when the outages outlasted what an
// autonomous worker waits for (the hard end, the graceful stop and the
// upload window), since workers then gave up.
func outageValidity(report *verdict.Report, outages []resumeRecord, bound time.Duration) {
	if len(outages) == 0 {
		return
	}
	var total int64
	for _, o := range outages {
		total += o.OutageNano
	}
	observed := float64(total) / 1e9
	passed := time.Duration(total) <= bound
	report.Validity = append(report.Validity, evidencev1.ValidityRecord{
		Signal: "controller_outage_seconds", Observed: observed, Limit: bound.Seconds(), Comparison: "lte", Passed: passed,
	})
	if !passed {
		markInvalid(report)
	}
}
