package controller

// A strict quorum (ADR-031): a strict execution admitted with
// Options.MinWorkers K below its slot count N defers worker preparation
// until the controller seals the fleet. Seal fixes the started slot count
// (the live holders, at least K), re-shards the plan over them, gives each
// a new fencing token greater than any before, and publishes
// fleet-seal.json (create-once) before any worker is told what to
// prepare. The workers then prepare once, for the sealed binding, and
// acknowledge the sealed fence; Start requires the prepared roster to be
// exactly the sealed one.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
)

// DefaultPrepareTimeout is how long a driver waits for the sealed workers
// of a strict quorum to prepare after the seal (controller
// --prepare-timeout, CreateRunRequest.prepare_timeout_nano).
const DefaultPrepareTimeout = 5 * time.Minute

// prepareMargin is added to the preparation bound a sealed worker is
// told, for the Start's delivery and clock uncertainty.
const prepareMargin = time.Minute

const (
	fleetSealFile   = "fleet-seal.json"
	fleetSealSchema = "typhon.execution.fleet-seal/v1"
)

// fleetSeal is fleet-seal.json.
type fleetSeal struct {
	Schema      string `json:"schema"`
	ExecutionID string `json:"execution_id"`
	// PlannedSlots is the admitted slot count (admission.json slots).
	PlannedSlots int `json:"planned_slots"`
	// MinWorkers is the admitted quorum (admission.json min_workers).
	MinWorkers int `json:"min_workers"`
	// SealedSlots is the started slot count: the roster's length.
	SealedSlots int `json:"sealed_slots"`
	// Roster is the sealed fleet, slot by slot, with the sealed fences.
	Roster         []startSlot `json:"roster"`
	SealedUnixNano int64       `json:"sealed_unix_nano"`
}

// sealMode reports whether this run seals its fleet before preparation:
// a strict execution that may start with fewer workers than planned.
func (m *Manager) sealMode() bool {
	return m.execID != "" && m.minWorkers > 0 && m.minWorkers < m.planned
}

// sealClosedLocked reports whether RegisterWorker is closed to new grants
// because the fleet is being sealed or is sealed (and not started; a
// started strict run refuses grants on its own).
func (m *Manager) sealClosedLocked() bool {
	return m.sealing || m.sealPublished
}

// Seal fixes a strict quorum's fleet. It needs a validated run in seal
// mode with at least MinWorkers live holders. The seal is durable before
// any worker learns its sealed binding; if a sealed holder is lost while
// it is written, the seal stands, no worker is told to prepare, and the
// execution can only be aborted and collected as a setup failure.
func (m *Manager) Seal(id Identity, runID string) error {
	if err := Authorize(id, ActionStart); err != nil {
		return err
	}
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	m.mu.Lock()
	if err := m.gateLocked(runID); err != nil {
		m.unlock()
		return err
	}
	switch {
	case !m.sealMode():
		m.unlock()
		return errors.New("controller: only a strict execution with --min-workers below --workers seals its fleet")
	case m.phase != PhaseValidated:
		ph := m.phase
		m.unlock()
		return fmt.Errorf("controller: cannot seal the fleet in phase %s", ph)
	case m.sealing || m.sealPublished:
		m.unlock()
		return errors.New("controller: the fleet is already sealed")
	case len(m.receipts) > 0 || len(m.bundles) > 0:
		// Receipts are keyed by slot and the seal re-numbers the slots.
		m.unlock()
		return errors.New("controller: evidence was stored before the seal; abort and collect the execution")
	}
	now := m.now()
	var live []string
	for i, sl := range m.slots {
		w := m.workers[sl.holder]
		if w == nil || w.evicted || !w.bound || w.slot != i || m.leaseDeadLocked(w.id, now) {
			continue
		}
		live = append(live, w.id)
	}
	if len(live) < m.minWorkers {
		n := len(live)
		m.unlock()
		return fmt.Errorf("controller: %d of %d workers registered, under --min-workers %d; the fleet was not sealed", n, m.planned, m.minWorkers)
	}
	k := len(live)
	var bindings []slotBinding
	if k > 1 {
		var err error
		if bindings, err = planSlots(k, m.plan, m.hardEnd); err != nil {
			m.unlock()
			return err
		}
	}
	// Every sealed fence is above every fence granted before, so an ack
	// or an upload with a pre-seal fence never matches a sealed lease.
	var base uint64
	for _, f := range m.fence {
		base = max(base, f)
	}
	for _, l := range m.leases {
		base = max(base, l.token)
	}
	fence := base + 1
	rec := fleetSeal{
		Schema: fleetSealSchema, ExecutionID: m.execID, PlannedSlots: m.planned, MinWorkers: m.minWorkers,
		SealedSlots: k, SealedUnixNano: now.UnixNano(),
	}
	for i, wid := range live {
		rec.Roster = append(rec.Roster, startSlot{Slot: i, WorkerID: wid, Fence: fence})
	}
	m.sealing = true
	dir := m.execDir()
	m.unlock()

	raw, err := json.MarshalIndent(rec, "", "  ")
	if err == nil {
		err = publishFile(dir, fleetSealFile, raw)
	}
	m.mu.Lock()
	defer m.unlock()
	m.sealing = false
	if err != nil {
		if _, serr := os.Lstat(filepath.Join(dir, fleetSealFile)); serr == nil || errors.Is(err, fs.ErrExist) {
			// A seal is on disk (an earlier one, or this one with its
			// directory sync failed): it stands, and this run can only
			// be aborted and collected.
			m.sealPublished = true
			return fmt.Errorf("controller: execution %s has a fleet seal on disk that this controller cannot act on (%v); abort and collect it", m.execID, err)
		}
		// Nothing was published, and no worker was told anything.
		return fmt.Errorf("controller: fleet seal for execution %s: %w", m.execID, err)
	}
	m.sealPublished = true
	now = m.now()
	for _, s := range rec.Roster {
		w := m.workers[s.WorkerID]
		if w == nil || w.evicted || !w.bound || m.leaseDeadLocked(s.WorkerID, now) {
			m.eventLocked(slog.LevelError, evRunSealed, "a sealed worker was lost while the seal was written; abort and collect the execution",
				workerAttr(s.WorkerID))
			return fmt.Errorf("controller: worker %s of the sealed fleet was lost while the seal was written; the execution cannot start (abort it and collect it as a setup failure)", s.WorkerID)
		}
	}
	m.applySealLocked(&rec, bindings)
	m.stateVersion++
	for _, s := range rec.Roster {
		w := m.workers[s.WorkerID]
		// Every heartbeat ack repeats the prepare command, so a frame that
		// does not fit a full inbox now still arrives within a heartbeat.
		w.inbox.push(scenarioFrame(&workerv1.ScenarioCommand{
			StateVersion: m.stateVersion,
			Command:      &workerv1.ScenarioCommand_Prepare{Prepare: m.prepareLocked(w)},
		}))
	}
	m.eventLocked(slog.LevelWarn, evRunSealed, "fleet sealed; the sealed workers prepare for their bindings",
		slog.Int("planned_workers", m.planned), slog.Int("sealed_workers", k), slog.Int("min_workers", m.minWorkers),
		slog.Uint64("fence", fence))
	return nil
}

// applySealLocked makes the sealed roster the run's fleet: the holders
// not in it lose their slots, the expected count becomes the sealed one,
// and each sealed holder gets its sealed binding and fence. Each lease
// is changed in place (a fresh grant would release the other leases on
// the same shard key). Open with resume calls it too, with no live
// leases.
func (m *Manager) applySealLocked(rec *fleetSeal, bindings []slotBinding) {
	inRoster := map[string]bool{}
	for _, s := range rec.Roster {
		inRoster[s.WorkerID] = true
	}
	for _, sl := range m.slots {
		if sl.holder == "" || inRoster[sl.holder] {
			continue
		}
		if w := m.workers[sl.holder]; w != nil {
			w.evicted, w.bound, w.slot = true, false, -1
		}
		if l := m.leases[sl.holder]; l != nil && l.state == leaseActive {
			l.state = leaseReleased
		}
	}
	m.expected = rec.SealedSlots
	m.bindings = bindings
	m.slots = make([]slotState, rec.SealedSlots)
	for _, s := range rec.Roster {
		w := m.workers[s.WorkerID]
		if w == nil {
			continue
		}
		b, _ := m.slotBindingLocked(s.Slot)
		w.slot = s.Slot
		w.bind(b)
		m.slots[s.Slot].holder = w.id
		if w.token != s.Fence {
			w.sealedFrom = w.token
		}
		w.token = s.Fence
		w.preparedFence = 0
		if l := m.leases[w.id]; l != nil {
			l.token = s.Fence
			l.scenario, l.shard, l.count = w.scenario, w.shard, w.count
		}
		key := shardKey{run: m.runID, scenario: w.scenario, shard: w.shard}
		m.fence[key] = max(m.fence[key], s.Fence)
	}
	sealed := *rec
	sealed.Roster = slices.Clone(rec.Roster)
	m.sealed = &sealed
	m.rebound = rec.SealedSlots < m.planned
}

// prepareLocked is w's PrepareScenario: its sealed binding and fence.
func (m *Manager) prepareLocked(w *workerState) *workerv1.PrepareScenario {
	return &workerv1.PrepareScenario{
		Binding:      m.shardBindingLocked(w),
		FencingToken: w.token,
		// The driver waits up to prepTimeout for every sealed worker to
		// prepare, then starts with the start lead: a worker that gave
		// up sooner would lose the sealed execution.
		PreparationTimeout: pbtime.Duration(m.prepTimeout + m.lead + prepareMargin),
	}
}

// shardBindingLocked is the part of w's binding a re-shard changes, as
// StartScenario.binding and PrepareScenario.binding carry it.
func (m *Manager) shardBindingLocked(w *workerState) *workerv1.RunBinding {
	return &workerv1.RunBinding{
		RunId:             m.runID,
		PlanContentDigest: append([]byte(nil), m.digest...),
		ScenarioIndex:     w.scenario,
		ShardId:           w.shard,
		ShardCount:        w.count,
		ScenarioIndices:   append([]uint32(nil), w.scenarios...),
		VuShardId:         w.vuShard,
		VuShardCount:      w.vuCount,
		DataShardId:       w.dataShard,
		DataShardCount:    w.dataCount,
	}
}

// inSealedRosterLocked reports whether w holds a sealed slot.
func (m *Manager) inSealedRosterLocked(w *workerState) bool {
	if m.sealed == nil || w == nil || w.evicted || !w.bound || w.slot < 0 || w.slot >= len(m.sealed.Roster) {
		return false
	}
	return m.sealed.Roster[w.slot].WorkerID == w.id
}

// checkSealRecord validates a fleet seal against its admission: schema,
// execution, planned slots and quorum, and a well-formed roster whose
// length is the sealed slot count, between the quorum and the plan.
func checkSealRecord(rec *fleetSeal, adm *admissionRecord) error {
	switch {
	case rec.Schema != fleetSealSchema || rec.ExecutionID != adm.ExecutionID:
		return errors.New("fleet-seal.json does not belong to this execution")
	case rec.PlannedSlots != adm.Slots || rec.MinWorkers != adm.MinWorkers:
		return errors.New("fleet-seal.json disagrees with the admission's slots or quorum")
	case rec.SealedSlots < adm.MinWorkers || rec.SealedSlots > adm.Slots || len(rec.Roster) != rec.SealedSlots:
		return errors.New("fleet-seal.json has an inconsistent sealed slot count")
	}
	seen := map[string]bool{}
	for i, s := range rec.Roster {
		if s.Slot != i || s.WorkerID == "" || s.Fence == 0 || seen[s.WorkerID] {
			return errors.New("fleet-seal.json has an invalid roster")
		}
		seen[s.WorkerID] = true
	}
	return nil
}

// sealedQuorum reports whether an admission record admitted a strict
// quorum, whose start needs a fleet seal.
func sealedQuorum(adm *admissionRecord) bool {
	return adm.MinWorkers > 0 && adm.MinWorkers < adm.Slots
}

// checkSealedRosterLocked holds a strict quorum's start to its seal: the
// fleet must be sealed, and the prepared roster must be the sealed one,
// slot for slot, with the sealed fences.
func (m *Manager) checkSealedRosterLocked(roster []startSlot) error {
	if !m.sealMode() {
		return nil
	}
	if m.sealed == nil {
		return errors.New("controller: a strict execution with --min-workers starts only once its fleet is sealed (seal it first)")
	}
	if !slices.Equal(roster, m.sealed.Roster) {
		return errors.New("controller: the prepared roster is not the sealed fleet")
	}
	return nil
}
