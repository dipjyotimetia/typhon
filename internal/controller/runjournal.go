package controller

// A resumable legacy run (Options.Resume without an ExecutionID, ADR-032)
// keeps a small journal so that a controller started again with the same
// evidence id picks the run up after a crash. Under
// <dir>/<evidence id>/journal/ it publishes:
//
//	open.json            at Open: the run and every option the verdict
//	                     depends on (create-once)
//	start.json           before any Start frame is visible: the start
//	                     instant and the started roster with its fences
//	                     (create-once)
//	controller-alive.json, resume-NNN.json
//	                     as for a strict execution (resume.go)
//	run-state.json       paused, was paused, interrupted, aborted
//	                     (replaced; strict executions keep it too)
//	finished.json        after the merged evidence is written: the exit
//	                     code (create-once); such a run never resumes
//
// and beside each stored bundle workers/<worker id>/receipt.json, written
// after the bundle is durable. A resumable run never hands a started slot
// to another worker, so the roster's fences name the only worker whose
// upload a slot accepts, as in a strict execution (ADR-026).

import (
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
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Files and schemas of a resumable legacy run's journal.
const (
	journalDirName   = "journal"
	journalOpenFile  = "open.json"
	journalStartFile = "start.json"
	runStateFile     = "run-state.json"
	finishedFile     = "finished.json"
	legacyReceipt    = "receipt.json"

	journalOpenSchema   = "typhon.run.journal-open/v1"
	journalStartSchema  = "typhon.run.journal-start/v1"
	runStateSchema      = "typhon.run.state/v1"
	finishedSchema      = "typhon.run.finished/v1"
	legacyReceiptSchema = "typhon.run.receipt/v1"
)

// journalOpen is journal/open.json: what a resumed controller must match.
type journalOpen struct {
	Schema       string  `json:"schema"`
	RunID        string  `json:"run_id"`
	EvidenceID   string  `json:"evidence_id"`
	PlanName     string  `json:"plan_name"`
	PlanDigest   string  `json:"plan_digest"`
	Workers      int     `json:"workers"`
	MinWorkers   int     `json:"min_workers,omitempty"`
	MaxLostShare float64 `json:"max_lost_share,omitempty"`
	HardEndNano  int64   `json:"hard_end_nano"`
	MaxArrivals  uint64  `json:"max_arrivals,omitempty"`
	// EngineVersion is the controller's build.
	EngineVersion string `json:"engine_version,omitempty"`
	// OptionsSHA256 covers the other options the verdict depends on (see
	// verdictOptionsDigest).
	OptionsSHA256 string `json:"options_sha256"`
	// SecretCheck tells whether a resumed controller holds the same auth
	// secret (see SecretCheck); the secret itself is never written.
	SecretCheck    string `json:"secret_check"`
	OpenedUnixNano int64  `json:"opened_unix_nano"`
}

// journalStart is journal/start.json. Once it exists the run may have
// sent load.
type journalStart struct {
	Schema                 string      `json:"schema"`
	RunID                  string      `json:"run_id"`
	EvidenceID             string      `json:"evidence_id"`
	WrittenUnixNano        int64       `json:"written_unix_nano"`
	ScheduledStartUnixNano int64       `json:"scheduled_start_unix_nano"`
	PlannedWorkers         int         `json:"planned_workers"`
	StartedWorkers         int         `json:"started_workers"`
	Roster                 []startSlot `json:"roster"`
	// FleetEngineVersion and FleetDataDigest are the identity the first
	// worker pinned (see checkFleetIdentityLocked).
	FleetEngineVersion string `json:"fleet_engine_version,omitempty"`
	FleetDataDigest    string `json:"fleet_data_digest,omitempty"`
}

// runStateRecord is run-state.json: the parts of the run's state that a
// resumed controller cannot read back from anything else.
type runStateRecord struct {
	Schema      string `json:"schema"`
	Paused      bool   `json:"paused"`
	WasPaused   bool   `json:"was_paused"`
	Interrupted bool   `json:"interrupted"`
	// WorkerLost: a strict run stopped its load for a lost worker.
	WorkerLost bool `json:"worker_lost,omitempty"`
	// Aborted: the operator aborted the run; it is never resumed.
	Aborted bool `json:"aborted,omitempty"`
}

// finishedRecord is journal/finished.json.
type finishedRecord struct {
	Schema           string `json:"schema"`
	RunID            string `json:"run_id"`
	EvidenceID       string `json:"evidence_id"`
	ExitCode         int    `json:"exit_code"`
	Partial          bool   `json:"partial"`
	FinishedUnixNano int64  `json:"finished_unix_nano"`
}

// legacyReceiptRecord is workers/<worker id>/receipt.json.
type legacyReceiptRecord struct {
	Schema   string `json:"schema"`
	WorkerID string `json:"worker_id"`
	Fence    uint64 `json:"fence"`
	SHA256   string `json:"sha256"`
	Size     int64  `json:"size"`
}

// runJournalDir is the journal directory of a legacy run.
func runJournalDir(dir, evidenceID string) string {
	return filepath.Join(dir, evidenceID, journalDirName)
}

// journalDir is where this run journals what a resumed controller reads:
// the execution directory of a strict execution, the journal directory of
// a legacy run, or "" when the run is not resumable. The caller holds m.mu
// or calls it after Open.
func (m *Manager) journalDir() string {
	if !m.resume || m.dir == "" {
		return ""
	}
	if m.execID != "" {
		return m.execDir()
	}
	if m.evidenceID == "" {
		return ""
	}
	return runJournalDir(m.dir, m.evidenceID)
}

// legacyJournal reports whether this is a resumable legacy run.
func (m *Manager) legacyJournal() bool { return m.resume && m.execID == "" }

// noHandoverLocked reports whether a slot may no longer go to another
// worker: a strict or resumable run that has started (ADR-026, ADR-032).
func (m *Manager) noHandoverLocked() bool {
	return (m.execID != "" || m.resume) && m.startedLocked()
}

// legacyQuorum is the quorum a legacy run records: MinWorkers when it
// may start with fewer workers than planned, zero otherwise.
func (m *Manager) legacyQuorum() int {
	if m.minWorkers > 0 && m.minWorkers < m.planned {
		return m.minWorkers
	}
	return 0
}

// verdictOptionsDigest covers the options that change the verdict and
// have no field of their own in open.json: the gates, --allow-pause and
// --max-clock-skew.
func (m *Manager) verdictOptionsDigest() string {
	gates := m.gates
	if gates == nil {
		gates = verdict.DefaultGates()
	}
	raw, _ := json.Marshal(struct {
		Gates        map[string]verdict.Gate `json:"gates"`
		AllowPause   bool                    `json:"allow_pause"`
		MaxClockSkew int64                   `json:"max_clock_skew_nano"`
	}{gates, m.allowPause, int64(m.maxSkew)})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// openRunJournal claims a new legacy run's evidence directory and
// publishes journal/open.json. A directory it created stays claimed: a
// run that could not write its journal is never resumed.
func (m *Manager) openRunJournal(plan journalOpen) error {
	if _, err := claimEvidenceDir(m.dir, plan.EvidenceID, nil); err != nil {
		return fmt.Errorf("%w (with --resume, a directory without a run journal is never resumed; choose a new --evidence-id)", err)
	}
	dir := runJournalDir(m.dir, plan.EvidenceID)
	if err := os.Mkdir(dir, 0o755); err != nil {
		return fmt.Errorf("controller: run journal: %w", err)
	}
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return fmt.Errorf("controller: run journal: %w", err)
	}
	raw, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	if err := publishFile(dir, journalOpenFile, raw); err != nil {
		return fmt.Errorf("controller: run journal: %w", err)
	}
	return nil
}

// journalOpenRecord is the open.json this manager writes, or must find.
func (m *Manager) journalOpenRecord(runID, evidenceID, planName string, sum [32]byte, hard time.Duration) journalOpen {
	return journalOpen{
		Schema: journalOpenSchema, RunID: runID, EvidenceID: evidenceID, PlanName: planName,
		PlanDigest: hex.EncodeToString(sum[:]), Workers: m.planned, MinWorkers: m.legacyQuorum(),
		MaxLostShare: m.maxLost, HardEndNano: int64(hard), MaxArrivals: m.budget,
		EngineVersion: m.engineVersion, OptionsSHA256: m.verdictOptionsDigest(),
		SecretCheck: SecretCheck(m.secret), OpenedUnixNano: m.now().UnixNano(),
	}
}

// loadRunJournal reads and checks a legacy run's journal for resume. The
// run must be this plan with the same options, build and secret; it must
// have started and must not have finished or been aborted. A stored
// bundle counts only when its receipt names the roster's worker and fence
// and its bytes match; any other is ignored (that slot is then missing,
// which never understates a loss).
func (m *Manager) loadRunJournal(want journalOpen) (*journal, error) {
	dir := runJournalDir(m.dir, want.EvidenceID)
	fail := func(format string, args ...any) error {
		return fmt.Errorf("controller: resume run %s: "+format, append([]any{want.EvidenceID}, args...)...)
	}
	var got journalOpen
	if err := readJSON(filepath.Join(dir, journalOpenFile), &got); err != nil {
		return nil, fail("open record: %w", err)
	}
	switch {
	case got.Schema != journalOpenSchema || got.RunID != want.RunID || got.EvidenceID != want.EvidenceID:
		return nil, fail("the journal is not this run's (run %q)", got.RunID)
	case got.SecretCheck != want.SecretCheck:
		return nil, fail("the auth secret differs from the one the run was opened with; resume with the same --secret")
	case got.PlanDigest != want.PlanDigest:
		return nil, fail("the plan differs from the journaled plan")
	case got.EngineVersion != want.EngineVersion:
		// Fail closed: a resuming controller that does not know its own
		// build (or one that differs) cannot vouch that it judges the run
		// as the one that opened it did. Empty matches only empty (a test
		// build that pins nothing).
		return nil, fail("opened with build %q, this is %q", got.EngineVersion, want.EngineVersion)
	case got.Workers != want.Workers || got.MinWorkers != want.MinWorkers || got.HardEndNano != want.HardEndNano ||
		got.MaxLostShare != want.MaxLostShare || got.MaxArrivals != want.MaxArrivals:
		return nil, fail("--workers, --min-workers, --max-lost-share, --max-arrivals or the hard end differ from the journal")
	case got.OptionsSHA256 != want.OptionsSHA256:
		return nil, fail("--gate, --allow-pause or --max-clock-skew differ from the journal")
	}
	if _, err := os.Stat(filepath.Join(dir, finishedFile)); err == nil {
		return nil, fail("the run already finished; its evidence is under %s", filepath.Dir(dir))
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, fail("finished record: %w", err)
	}
	j := &journal{receipts: map[int]*uploadReceipt{}, bundles: map[int]storedEvidence{}}
	if err := m.loadRunState(dir, j); err != nil {
		return nil, fail("%w", err)
	}
	var st journalStart
	if err := readJSON(filepath.Join(dir, journalStartFile), &st); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fail("the run never started; run it again with a new --evidence-id")
		}
		return nil, fail("start record: %w", err)
	}
	if err := checkJournalStart(&st, &want); err != nil {
		return nil, fail("%w", err)
	}
	j.legacy = &st
	j.roster = st.Roster
	j.startAt = st.ScheduledStartUnixNano
	for i, slot := range st.Roster {
		ev, ok := m.loadLegacyBundle(filepath.Dir(dir), slot)
		if ok {
			j.bundles[i] = ev
		}
	}
	j.alive = st.WrittenUnixNano
	if err := m.loadOutages(dir, "", want.EvidenceID, j); err != nil {
		return nil, err
	}
	return j, nil
}

// checkJournalStart checks start.json against open.json.
func checkJournalStart(st *journalStart, open *journalOpen) error {
	min := open.Workers
	if open.MinWorkers > 0 {
		min = open.MinWorkers
	}
	if st.Schema != journalStartSchema || st.RunID != open.RunID || st.EvidenceID != open.EvidenceID || st.ScheduledStartUnixNano <= 0 ||
		st.PlannedWorkers != open.Workers || st.StartedWorkers < max(min, 1) || st.StartedWorkers > open.Workers || len(st.Roster) != st.StartedWorkers {
		return errors.New("the start record does not match the open record")
	}
	seen := map[string]bool{}
	for i, s := range st.Roster {
		if s.Slot != i || !validWorkerID(s.WorkerID) || s.Fence == 0 || seen[s.WorkerID] {
			return fmt.Errorf("the start record's roster is malformed at slot %d", i)
		}
		seen[s.WorkerID] = true
	}
	return nil
}

// loadLegacyBundle returns a roster worker's stored bundle when its
// receipt names the worker and fence and the bytes match it.
func (m *Manager) loadLegacyBundle(runDir string, slot startSlot) (storedEvidence, bool) {
	wdir := filepath.Join(runDir, "workers", slot.WorkerID)
	var rec legacyReceiptRecord
	if err := readJSON(filepath.Join(wdir, legacyReceipt), &rec); err != nil {
		return storedEvidence{}, false
	}
	if rec.Schema != legacyReceiptSchema || rec.WorkerID != slot.WorkerID || rec.Fence != slot.Fence {
		return storedEvidence{}, false
	}
	bundle := filepath.Join(wdir, "bundle.bin")
	body, err := os.ReadFile(bundle)
	if err != nil {
		return storedEvidence{}, false
	}
	sum := sha256.Sum256(body)
	if hex.EncodeToString(sum[:]) != rec.SHA256 || int64(len(body)) != rec.Size {
		return storedEvidence{}, false
	}
	ev, err := inspectBundleLimits(body, m.bundleLimits)
	if err != nil {
		return storedEvidence{}, false
	}
	ev.bundle = bundle
	return ev, true
}

// loadRunState reads run-state.json into j when it exists. An aborted run
// is never resumed.
func (m *Manager) loadRunState(dir string, j *journal) error {
	var st runStateRecord
	if err := readJSON(filepath.Join(dir, runStateFile), &st); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("run state: %w", err)
	}
	if st.Schema != runStateSchema {
		return errors.New("run-state.json is not a known run state record")
	}
	if st.Aborted {
		return errors.New("the run was aborted; it is never resumed")
	}
	j.state = st
	return nil
}

// loadOutages reads controller-alive.json and the resume-NNN.json records
// of an earlier controller of this run into j. An outage record that
// cannot be read would be dropped from controller_outage_seconds, and the
// next one would reuse its number: that fails the resume.
func (m *Manager) loadOutages(dir, execID, evidenceID string, j *journal) error {
	var alive aliveRecord
	if err := readJSON(filepath.Join(dir, aliveFile), &alive); err == nil && alive.ExecutionID == execID && alive.EvidenceID == evidenceID && alive.UnixNano > j.alive {
		j.alive = alive.UnixNano
	}
	name := cmp.Or(execID, evidenceID)
	for n := 1; ; n++ {
		var rec resumeRecord
		if err := readJSON(filepath.Join(dir, fmt.Sprintf("%s%03d.json", resumePrefix, n)), &rec); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("controller: resume %s: outage record %d: %w", name, n, err)
		}
		if rec.Schema != resumeSchema || rec.ExecutionID != execID || rec.EvidenceID != evidenceID || rec.Number != n || rec.OutageNano < 0 {
			whose := "run's"
			if execID != "" {
				whose = "execution's"
			}
			return fmt.Errorf("controller: resume %s: outage record %d is not this %s", name, n, whose)
		}
		j.outages = append(j.outages, rec)
	}
}

// writeRunStart publishes a resumable legacy run's start.json before any
// Start frame is visible: every slot must have a live holder, since no
// slot is granted after the start. The caller holds lifeMu.
func (m *Manager) writeRunStart(runID string) ([]startSlot, time.Time, error) {
	m.mu.Lock()
	err := m.gateLocked(runID)
	if err == nil && m.phase != PhaseValidated {
		err = transitionError(m.phase, PhaseRunning)
	}
	now := m.now()
	var roster []startSlot
	if err == nil {
		roster, err = m.liveRosterLocked(now)
	}
	rec := journalStart{
		Schema: journalStartSchema, RunID: m.runID, EvidenceID: m.evidenceID, WrittenUnixNano: now.UnixNano(),
		ScheduledStartUnixNano: now.Add(m.lead).UnixNano(), PlannedWorkers: m.planned, StartedWorkers: len(m.slots),
		Roster: roster, FleetEngineVersion: m.fleetVersion,
	}
	if m.fleetData != nil {
		rec.FleetDataDigest = hex.EncodeToString(m.fleetData)
	}
	dir := m.journalDir()
	m.unlock()
	if err != nil {
		return nil, time.Time{}, err
	}
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return nil, time.Time{}, err
	}
	if err := publishFile(dir, journalStartFile, raw); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, time.Time{}, fmt.Errorf("controller: run %s already has a start record; it is never started twice", rec.EvidenceID)
		}
		return nil, time.Time{}, fmt.Errorf("controller: journal the start of run %s: %w", rec.EvidenceID, err)
	}
	return roster, time.Unix(0, rec.ScheduledStartUnixNano), nil
}

// liveRosterLocked is a resumable legacy run's roster: every slot's live
// holder and its fence.
func (m *Manager) liveRosterLocked(now time.Time) ([]startSlot, error) {
	if len(m.slots) == 0 {
		return nil, errors.New("controller: a resumable run needs an expected worker count")
	}
	roster := make([]startSlot, 0, len(m.slots))
	for i, slot := range m.slots {
		w := m.workers[slot.holder]
		if w == nil || w.evicted || !w.bound || w.slot != i || m.leaseDeadLocked(w.id, now) {
			return nil, fmt.Errorf("controller: a resumable run starts only with a live worker in every slot (slot %d has none), since no slot is granted after its start", i)
		}
		roster = append(roster, startSlot{Slot: i, WorkerID: w.id, Fence: w.token})
	}
	return roster, nil
}

// persistState applies mod to the journaled run state and writes
// run-state.json, when the run is resumable. It returns the record as it
// was before.
func (m *Manager) persistState(mod func(*runStateRecord)) (runStateRecord, error) {
	m.mu.Lock()
	dir := m.journalDir()
	m.unlock()
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	prev := m.journaled
	if dir == "" {
		return prev, nil
	}
	next := prev
	mod(&next)
	next.Schema = runStateSchema
	raw, err := json.MarshalIndent(next, "", "  ")
	if err == nil {
		err = replaceFile(dir, runStateFile, raw)
	}
	if err == nil {
		err = syncDir(dir)
	}
	if err != nil {
		return prev, fmt.Errorf("controller: journal the run state: %w", err)
	}
	m.journaled = next
	return prev, nil
}

// journalChange journals the run state a phase change will reach before
// its frames go out, when the run is in phase from (any phase when from is
// empty). It returns how to take the change back if the phase change then
// fails.
func (m *Manager) journalChange(runID string, from Phase, mod, undo func(*runStateRecord)) (func(), error) {
	m.mu.Lock()
	ok := m.gateLocked(runID) == nil && (from == "" || m.phase == from) && m.journalDir() != ""
	m.unlock()
	if !ok {
		// Not resumable, or the change is refused anyway.
		return func() {}, nil
	}
	if _, err := m.persistState(mod); err != nil {
		return func() {}, err
	}
	return func() {
		if _, err := m.persistState(undo); err != nil {
			m.event(slog.LevelWarn, evRunRehydrated, "could not take back the journaled run state", slog.String("error", err.Error()))
		}
	}, nil
}

// writeFinished publishes a resumable legacy run's finished.json once its
// merged evidence is written.
func writeFinished(in *finishInput, exitCode int, partial bool, now time.Time) error {
	raw, err := json.MarshalIndent(finishedRecord{
		Schema: finishedSchema, RunID: in.runName, EvidenceID: in.runID, ExitCode: exitCode, Partial: partial,
		FinishedUnixNano: now.UnixNano(),
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := publishFile(in.journal, finishedFile, raw); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("controller: journal the finished run: %w", err)
	}
	return nil
}

// writeUploadReceipt makes a resumable legacy run's stored bundle durable
// and records its receipt beside it: a resumed controller counts the
// bundle only when the receipt matches.
func writeUploadReceipt(path, workerID string, fence uint64, sum [sha256.Size]byte) error {
	dir := filepath.Dir(path)
	if err := syncDir(dir); err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(legacyReceiptRecord{
		Schema: legacyReceiptSchema, WorkerID: workerID, Fence: fence, SHA256: hex.EncodeToString(sum[:]), Size: info.Size(),
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := replaceFile(dir, legacyReceipt, raw); err != nil {
		return err
	}
	return syncDir(dir)
}

// syncFile fsyncs the file at path.
func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
