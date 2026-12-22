package run

import (
	"sync"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
)

// Phase and byte evidence keys (contracts/TIMING.md, "Phases"):
//
//	phase_nano:<phase>                     histogram, every op of the run
//	phase_nano:<phase>:<scenario>.<step>   histogram, per op step
//	bytes.<scenario>.sent                  counter
//	bytes.<scenario>.received              counter
//
// The step series joins scenario and step with "." (like plan metric keys)
// rather than "/": a run-total histogram is written to the evidence bundle
// as histograms/<series>.pb, so a series key cannot hold a path separator.
const phaseSeriesPrefix = "phase_nano:"

// runPhaseKeys are the run-wide phase series, by canonical phase index.
var runPhaseKeys = func() (out [opmeta.NumPhases]string) {
	for i, p := range opmeta.Phases {
		out[i] = phaseSeriesPrefix + p
	}
	return out
}()

// PhaseSeries is the run-wide evidence histogram of a phase.
func PhaseSeries(phase string) string { return phaseSeriesPrefix + phase }

// PhaseStepSeries is the per-step evidence histogram of a phase.
func PhaseStepSeries(phase, scenario, step string) string {
	return phaseSeriesPrefix + phase + ":" + scenario + "." + step
}

// maxSeriesKey is the longest histogram series a bundle can hold: it is
// written as histograms/<series>.pb, one file name of at most 255 bytes,
// and the controller refuses longer series. A per-step phase series of a
// step whose names are too long is not recorded; the run-wide one is.
const maxSeriesKey = 255 - len(".pb")

// stepSeries is PhaseStepSeries, or "" when the key would be too long.
func stepSeries(phase, scenario, step string) string {
	if k := PhaseStepSeries(phase, scenario, step); len(k) <= maxSeriesKey {
		return k
	}
	return ""
}

// ScenarioBytesKeys are a scenario's byte counters.
func ScenarioBytesKeys(scenario string) (sent, received string) {
	return "bytes." + scenario + ".sent", "bytes." + scenario + ".received"
}

// MessagesSentKey and MessagesReceivedKey count the messages (gRPC stream
// frames, WebSocket messages) that ops reported through
// opmeta.AddMessages, run-wide; per step they are
// messages.<scenario>.<step>.sent and .received (StepMessagesKeys).
const (
	MessagesSentKey     = "messages.sent"
	MessagesReceivedKey = "messages.received"
)

// StepMessagesKeys are the per-step message counters of a step.
func StepMessagesKeys(scenario, step string) (sent, received string) {
	return "messages." + scenario + "." + step + ".sent", "messages." + scenario + "." + step + ".received"
}

// StepUnconfirmedKey counts the messages a step wrote to a stream or
// connection that then ended without a reply to them
// (opmeta.AddUnconfirmed): the server may or may not have read them. On a
// gRPC stream step they are part of its sent messages; on WebSocket they
// count on the ws_receive that waited for the reply, and the message is in
// the sent count of the ws_send before it.
func StepUnconfirmedKey(scenario, step string) string {
	return "messages." + scenario + "." + step + ".unconfirmed"
}

// StepUnrecognisedKeys count a step's failed receives that dropped
// messages they did not match and had no failOn to know a failure by
// (opmeta.SetUnrecognised): an error reply may have been among them, and
// the op then waited on to its timeout. n is how many of the step's
// latency samples they are and nanos those samples' exact sum;
// StepUnrecognisedSeries is their histogram.
func StepUnrecognisedKeys(scenario, step string) (n, nanos string) {
	k := "messages." + scenario + "." + step + ".unrecognised"
	return k, k + "_nano"
}

// StepUnrecognisedSeries is the evidence histogram of those latencies, or
// "" when the key would be too long.
func StepUnrecognisedSeries(scenario, step string) string {
	if k := record.UnrecognisedPrefix + scenario + "." + step; len(k) <= maxSeriesKey {
		return k
	}
	return ""
}

// StepCutOffKeys are the per-step counts of requests the run's end cut
// off: uncounted are the step's share of ops.cut_off, which are in no
// request count, and counted its share of ops.failed.cut_off, which are in
// the step's total and errors. Neither says whether the server got the
// request.
func StepCutOffKeys(scenario, step string) (uncounted, counted string) {
	return "cut_off." + scenario + "." + step + ".uncounted", "cut_off." + scenario + "." + step + ".counted"
}

// opKeys are the prebuilt evidence keys of one (scenario, step): its phase
// series and its scenario's byte counters, so recording an op builds no
// strings.
type opKeys struct {
	scenario, step string
	canon          [opmeta.NumPhases]string
	sent, received string
	// msgSent and msgRecv are the step's message counters.
	msgSent, msgRecv string
	// msgUnconfirmed counts messages the server may not have read
	// (StepUnconfirmedKey).
	msgUnconfirmed string
	// unrecognised counts its receives that may have dropped the answer,
	// unrecognisedNanos sums their latency and unrecognisedSeries is its
	// histogram ("" when it has none).
	unrecognised, unrecognisedNanos, unrecognisedSeries string
	// cutUncounted and cutCounted are its cut-off requests.
	cutUncounted, cutCounted string

	mu    sync.Mutex
	extra map[string][2]string // extra phase name -> run-wide and per-step series
}

func newOpKeys(scenario, step string) *opKeys {
	k := &opKeys{scenario: scenario, step: step}
	for i, p := range opmeta.Phases {
		k.canon[i] = stepSeries(p, scenario, step)
	}
	k.sent, k.received = ScenarioBytesKeys(scenario)
	k.msgSent, k.msgRecv = StepMessagesKeys(scenario, step)
	k.msgUnconfirmed = StepUnconfirmedKey(scenario, step)
	k.unrecognised, k.unrecognisedNanos = StepUnrecognisedKeys(scenario, step)
	k.unrecognisedSeries = StepUnrecognisedSeries(scenario, step)
	k.cutUncounted, k.cutCounted = StepCutOffKeys(scenario, step)
	return k
}

// extraKeys are the run-wide and per-step series of an extra phase. Extra
// names are already capped per run (opmeta.PhaseNames), so the map stays
// small.
func (k *opKeys) extraKeys(name string) (run, step string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if s, ok := k.extra[name]; ok {
		return s[0], s[1]
	}
	if k.extra == nil {
		k.extra = map[string][2]string{}
	}
	s := [2]string{PhaseSeries(name), stepSeries(name, k.scenario, k.step)}
	k.extra[name] = s
	return s[0], s[1]
}

type opKeyID struct {
	scenario uint32
	step     *planv1.Step
}

// opKeyTable maps an op to its keys. Every op step of every scenario is
// built up front and read without a lock; an op outside its scenario's
// step range (or with no plan step) is built on first use under a lock.
type opKeyTable struct {
	byOp      map[opKeyID]*opKeys
	scenNames []string
	stepNames map[*planv1.Step]string

	mu   sync.Mutex
	late map[opKeyID]*opKeys
}

func newOpKeyTable(plan *planv1.Plan, scenNames []string) *opKeyTable {
	t := &opKeyTable{byOp: map[opKeyID]*opKeys{}, scenNames: scenNames, stepNames: map[*planv1.Step]string{}}
	for st, info := range stepInfos(plan) {
		t.stepNames[st] = info.name
	}
	steps := plan.GetSteps()
	for i := range plan.GetScenarios() {
		begin, end := scenarioRange(plan, i)
		for k := begin; k < end && k < len(steps); k++ {
			st := steps[k]
			if !isOpStep(st) {
				continue
			}
			t.byOp[opKeyID{uint32(i), st}] = newOpKeys(t.scenario(uint32(i)), t.stepNames[st])
		}
	}
	return t
}

func isOpStep(st *planv1.Step) bool {
	switch st.GetOpcode() {
	case planv1.Opcode_OPCODE_OP, planv1.Opcode_OPCODE_STREAM_OPEN, planv1.Opcode_OPCODE_STREAM_SEND, planv1.Opcode_OPCODE_STREAM_RECV, planv1.Opcode_OPCODE_STREAM_CLOSE:
		return true
	}
	return false
}

func (t *opKeyTable) scenario(i uint32) string {
	if int(i) < len(t.scenNames) {
		return t.scenNames[i]
	}
	return "scenario_" + itoa(uint64(i))
}

func (t *opKeyTable) forOp(scenario uint32, st *planv1.Step) *opKeys {
	id := opKeyID{scenario, st}
	if k := t.byOp[id]; k != nil {
		return k
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if k := t.late[id]; k != nil {
		return k
	}
	if t.late == nil {
		t.late = map[opKeyID]*opKeys{}
	}
	name, ok := t.stepNames[st]
	if !ok {
		name = "unknown"
	}
	k := newOpKeys(t.scenario(scenario), name)
	t.late[id] = k
	return k
}

// skippedPhase reports a connection phase that did not happen: dns,
// connect and tls are 0 on a reused connection (contracts/TIMING.md). Such
// a phase is not sampled, so its histogram covers only the requests that
// opened a connection; recorded, the histogram's 1us floor showed 70,000
// reused connections as connect 0.001 ms each.
func skippedPhase(i int, nanos int64) bool {
	return nanos <= 0 && (i == phaseDNS || i == phaseConnect || i == phaseTLS)
}

var (
	phaseDNS     = opmeta.PhaseIndex(opmeta.PhaseDNS)
	phaseConnect = opmeta.PhaseIndex(opmeta.PhaseConnect)
	phaseTLS     = opmeta.PhaseIndex(opmeta.PhaseTLS)
)

// countTraffic adds the bytes and messages an op put on and took off the
// wire, run-wide and for its scenario (bytes) and step (messages).
func countTraffic(tx record.Tx, k *opKeys, op *interp.OpSample) {
	if op.BytesSent > 0 {
		tx.Add("bytes.sent", uint64(op.BytesSent))
		tx.Add(k.sent, uint64(op.BytesSent))
	}
	if op.BytesRecv > 0 {
		tx.Add("bytes.received", uint64(op.BytesRecv))
		tx.Add(k.received, uint64(op.BytesRecv))
	}
	if op.MsgsSent > 0 {
		tx.Add(MessagesSentKey, uint64(op.MsgsSent))
		tx.Add(k.msgSent, uint64(op.MsgsSent))
	}
	if op.MsgsRecv > 0 {
		tx.Add(MessagesReceivedKey, uint64(op.MsgsRecv))
		tx.Add(k.msgRecv, uint64(op.MsgsRecv))
	}
	if op.MsgsUnconfirmed > 0 {
		tx.Add(k.msgUnconfirmed, uint64(op.MsgsUnconfirmed))
	}
}

// recordUnrecognised records an unrecognised op's latency once more on its
// own, beside its sample in the step's latency series.
func recordUnrecognised(tx record.Tx, k *opKeys, nanos int64) {
	tx.Add(k.unrecognised, 1)
	tx.Add(k.unrecognisedNanos, uint64(nanos))
	if k.unrecognisedSeries != "" {
		tx.Observe(k.unrecognisedSeries, nanos)
	}
}

// recordPhasesAndBytes adds an op's phase samples and its traffic
// (countTraffic) inside the op's recorder transaction. Values are nanoseconds; the
// evidence histograms floor them at 1us.
func recordPhasesAndBytes(tx record.Tx, k *opKeys, op *interp.OpSample) {
	countTraffic(tx, k, op)
	ps := &op.Phases
	for i := range opmeta.NumPhases {
		if ps.Has(i) && !skippedPhase(i, ps.Nanos[i]) {
			tx.Observe(runPhaseKeys[i], ps.Nanos[i])
			if k.canon[i] != "" {
				tx.Observe(k.canon[i], ps.Nanos[i])
			}
		}
	}
	for _, x := range ps.Extra {
		run, step := k.extraKeys(x.Name)
		tx.Observe(run, x.Nanos)
		if step != "" {
			tx.Observe(step, x.Nanos)
		}
	}
}
