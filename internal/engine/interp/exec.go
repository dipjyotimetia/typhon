package interp

import (
	"context"
	"errors"
	"strings"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
)

var (
	defaultClock   port.Clock       = port.NewSystem()
	defaultAdapter port.AdapterPort = nopAdapter{}
	okOutcome                       = &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}
)

type nopAdapter struct{}

func (nopAdapter) Prepare(context.Context, map[string]string, map[string]string) error { return nil }
func (nopAdapter) OpenSession(context.Context, string, map[string]string) error        { return nil }
func (nopAdapter) CloseSession(context.Context, string) error                          { return nil }
func (nopAdapter) Execute(_ context.Context, req port.ExecuteRequest) (*adapterv1.Outcome, error) {
	return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, OpId: req.OpID}, nil
}
func (nopAdapter) Stream(_ context.Context, _ planv1.Opcode, req port.ExecuteRequest) (*adapterv1.Outcome, error) {
	return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, OpId: req.OpID}, nil
}
func (nopAdapter) Teardown(context.Context) error { return nil }
func (nopAdapter) Credits() int                   { return 1 }

// Execute runs req.Plan's scenario from its entry step until END, failure,
// abort, or the dispatch ceiling.
func Execute(ctx context.Context, req Request) (Result, error) {
	if req.Plan == nil {
		return Result{}, errNilPlan
	}
	if int(req.Scenario) >= len(req.Plan.Scenarios) || req.Plan.Scenarios[req.Scenario] == nil {
		return Result{}, errBadScenario
	}
	if ctx == nil {
		ctx = context.Background()
	}
	clock := req.Clock
	if clock == nil {
		clock = defaultClock
	}
	adapter := req.Adapter
	if adapter == nil {
		adapter = defaultAdapter
	}
	limit := req.CaptureLimit
	if limit <= 0 {
		limit = defaultCaptureLimit
	}
	pool := req.Pool
	if pool == nil {
		slots := max(int(req.Plan.Scenarios[req.Scenario].VariableSlotCount), 8)
		pool = NewPool(1, slots, limit)
	}
	sess := pool.Get()
	sess.bind(ctx, req, clock, adapter, pool, limit)
	res, err := sess.dispatch(req.Plan.Scenarios[req.Scenario].EntryStepIndex)
	pool.Put(sess)
	return res, err
}

func (s *Session) bind(ctx context.Context, req Request, clock port.Clock, adapter port.AdapterPort, pool *Pool, limit int) {
	s.ctx = ctx
	s.runCtx = ctx
	s.plan = req.Plan
	s.clock = clock
	s.adapter = adapter
	s.corr = req.Correlator
	s.pool = pool
	s.sessionKey = req.SessionKey
	s.secrets = req.Secrets
	s.opTimeout = req.OpTimeout
	if s.opTimeout == 0 {
		s.opTimeout = DefaultOpTimeout
	} else if s.opTimeout < 0 {
		s.opTimeout = 0
	}
	s.adapterTimeouts = req.AdapterOpTimeouts
	s.seed = req.Seed
	s.shard = req.Shard
	s.arrival = req.ArrivalIndex
	s.debug = req.Debug
	s.onOp, s.onCheck = req.OnOp, req.OnCheck
	s.intended = req.IntendedMono
	s.limit = limit
	s.ensureCapture(limit)
	for i, v := range req.InitialSlots {
		if i >= len(s.slots) {
			break
		}
		s.slots[i] = v
	}
}

func (s *Session) dispatch(pc uint32) (Result, error) {
	if s.plan != nil {
		s.ensureLoop(len(s.plan.Steps))
	}
	// from is the pc of the previously dispatched instruction (-1 before
	// the first), so a LOOP header can tell a fresh entry from a return
	// through its own body.
	from, cur := int64(-1), int64(-1)
	for {
		from, cur = cur, int64(pc)
		if s.ctx == nil || s.ctx.Err() != nil {
			return s.abort()
		}
		if s.steps >= maxDispatches {
			return s.fail(0, detailStepLimit)
		}
		if s.plan == nil || int(pc) >= len(s.plan.Steps) {
			return s.fail(0, detailRange)
		}
		step := s.plan.Steps[pc]
		if step == nil {
			return s.fail(0, detailRange)
		}
		s.steps++
		s.failPC = pc
		if s.debug {
			s.pushTrace(pc, step)
		}
		switch step.Opcode {
		case planv1.Opcode_OPCODE_END:
			return s.finish(StatusCompleted, 0)
		case planv1.Opcode_OPCODE_OP:
			res, err, stop := s.invoke(step, false)
			if stop {
				return res, err
			}
			pc++
		case planv1.Opcode_OPCODE_STREAM_OPEN, planv1.Opcode_OPCODE_STREAM_SEND, planv1.Opcode_OPCODE_STREAM_RECV, planv1.Opcode_OPCODE_STREAM_CLOSE:
			res, err, stop := s.invoke(step, true)
			if stop {
				return res, err
			}
			pc++
		case planv1.Opcode_OPCODE_SET:
			if int(step.HandleSlot) >= len(s.slots) {
				return s.fail(0, detailRange)
			}
			if idx, ok := exprIndex(plantoken.StepExprID(step), s.plan); ok {
				val, budget, err := s.eval(idx)
				if err != nil {
					if budget {
						return s.fail(0, detailBudget)
					}
					return s.fail(0, detailCEL)
				}
				str, ok := formatCEL(val)
				if !ok {
					return s.fail(0, detailCEL)
				}
				s.slots[step.HandleSlot] = str
			} else {
				if !s.render(step.TemplateIndex) {
					return s.fail(0, detailCapture)
				}
				s.slots[step.HandleSlot] = string(s.capture)
			}
			pc++
		case planv1.Opcode_OPCODE_ASSERT:
			if name, soft := strings.CutPrefix(step.Kind, CheckKindPrefix); soft {
				s.check(name, step)
				pc++
				continue
			}
			class := step.FailureClass
			if class == 0 {
				class = 1
			}
			idx, ok := exprIndex(plantoken.StepExprID(step), s.plan)
			if !ok {
				return s.fail(class, detailAssert)
			}
			val, budget, err := s.eval(idx)
			if err != nil {
				if budget {
					return s.fail(0, detailBudget)
				}
				return s.fail(0, detailCEL)
			}
			if !truthy(val) {
				return s.fail(class, detailAssert)
			}
			pc++
		case planv1.Opcode_OPCODE_JUMP:
			pc = step.TargetStepIndex
		case planv1.Opcode_OPCODE_JUMP_IF:
			idx, ok := exprIndex(plantoken.StepExprID(step), s.plan)
			if !ok {
				return s.fail(0, detailCEL)
			}
			val, budget, err := s.eval(idx)
			if err != nil {
				if budget {
					return s.fail(0, detailBudget)
				}
				return s.fail(0, detailCEL)
			}
			if truthy(val) {
				pc = step.TargetStepIndex
			} else {
				pc++
			}
		case planv1.Opcode_OPCODE_LOOP:
			pc = s.loopAt(pc, step, from)
		case planv1.Opcode_OPCODE_FORK:
			if !s.spawn(step) {
				return s.fail(0, detailFork)
			}
			pc++
		case planv1.Opcode_OPCODE_JOIN:
			status, class, err, stop := s.join(joinPolicy(step))
			if err != nil {
				s.noteDetail(detailFork)
				return s.finish(StatusFailed, class)
			}
			if stop {
				if status == StatusAborted {
					return s.abort()
				}
				return s.fail(class, detailFork)
			}
			pc++
		case planv1.Opcode_OPCODE_PAUSE:
			d := time.Duration(0)
			if step.TimeoutNano > 0 {
				d = time.Duration(step.TimeoutNano)
			}
			if hi, ok := PauseRangeMax(step.Kind); ok {
				if hi < d {
					return s.fail(0, detailRange)
				}
				d = UniformDuration(d, hi, uint64(s.seed), uint64(s.shard), uint64(s.arrival), uint64(pc), uint64(s.steps))
			}
			if s.clock == nil {
				return s.fail(0, detailRange)
			}
			if err := s.clock.Sleep(s.ctx, d); err != nil {
				return s.abort()
			}
			pc++
		case planv1.Opcode_OPCODE_AWAIT_REG:
			key, budget, ok := s.correlationKey(step)
			if !ok {
				if budget {
					return s.fail(0, detailBudget)
				}
				return s.fail(0, detailCEL)
			}
			if int(step.HandleSlot) >= len(s.slots) {
				return s.fail(0, detailRange)
			}
			s.slots[step.HandleSlot] = key
			if s.corr != nil {
				s.corr.Register(key)
			}
			pc++
		case planv1.Opcode_OPCODE_AWAIT:
			key, budget, ok := s.correlationKey(step)
			if !ok {
				if budget {
					return s.fail(0, detailBudget)
				}
				return s.fail(0, detailAwait)
			}
			if s.corr == nil {
				return s.fail(0, detailAwait)
			}
			timeout := time.Duration(0)
			if step.TimeoutNano > 0 {
				timeout = time.Duration(step.TimeoutNano)
			}
			payload, err := s.corr.Await(s.ctx, key, timeout)
			if err != nil {
				if s.runCtx != nil && s.runCtx.Err() != nil {
					s.cutAwaiting = true
				}
				if s.ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return s.abort()
				}
				return s.fail(0, detailAwait)
			}
			s.outcome = &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, CapturesJson: payload}
			pc++
		case planv1.Opcode_OPCODE_BIND:
			if s.outcome == nil || len(step.CaptureIndexes) == 0 || s.plan == nil {
				return s.fail(0, detailBind)
			}
			doc := newCapDoc(s.outcome.CapturesJson)
			for _, id := range step.CaptureIndexes {
				if int(id) >= len(s.plan.Captures) || s.plan.Captures[id] == nil {
					return s.fail(0, detailBind)
				}
				c := s.plan.Captures[id]
				val, ok := doc.apply(c)
				if !ok {
					return s.fail(0, detailBind)
				}
				if len(val) > s.limit {
					return s.fail(0, detailCapture)
				}
				if int(c.TargetSlot) >= len(s.slots) {
					return s.fail(0, detailRange)
				}
				s.slots[c.TargetSlot] = val
			}
			pc++
		case planv1.Opcode_OPCODE_TXN_BEGIN:
			s.txn++
			pc++
		case planv1.Opcode_OPCODE_TXN_END:
			if s.txn == 0 {
				return s.fail(0, detailTxn)
			}
			s.txn--
			pc++
		default:
			return s.fail(0, detailRange)
		}
	}
}

// loopAt applies the LOOP header. The body does not implicit-jump; a JUMP
// at BodyEndIndex is what returns here. When the remaining count is already 0,
// the counter is cleared and pc moves to the instruction after BodyEndIndex,
// which is the instruction after that back-edge.
//
// from is the pc dispatched just before this header. Arriving from inside
// the body [BodyStartIndex, BodyEndIndex] (the back-edge, or a jump within the body
// back to the header) continues the current run of the loop. Arriving from
// anywhere else is a fresh entry and restarts the count, so a jumpIf that
// left the body early (a "break") cannot leave a stale counter behind.
func (s *Session) loopAt(pc uint32, step *planv1.Step, from int64) uint32 {
	idx := int(pc)
	if idx >= len(s.loopRem) {
		s.ensureLoop(idx + 1)
	}
	if from < int64(step.BodyStartIndex) || from > int64(step.BodyEndIndex) {
		s.loopRem[idx] = -1
	}
	if s.loopRem[idx] < 0 {
		s.loopRem[idx] = int64(step.LoopBound)
	}
	if s.loopRem[idx] == 0 {
		s.loopRem[idx] = -1
		return step.BodyEndIndex + 1
	}
	s.loopRem[idx]--
	return step.BodyStartIndex
}

func (s *Session) invoke(step *planv1.Step, stream bool) (Result, error, bool) {
	if !s.render(step.TemplateIndex) {
		res, err := s.fail(0, detailCapture)
		return res, err, true
	}
	// A step without its own timeout gets the session default, so a
	// target that never answers times the op out rather than holding the
	// journey (and its executor) until the run is cut. Stream steps keep
	// their own semantics: a stream may legitimately stay open.
	timeout := step.TimeoutNano
	if timeout <= 0 && !stream {
		// The adapter's defaultTimeout, when the plan sets one, else the
		// session default. The adapters only apply their own default when
		// the op has no deadline, which this one always has.
		if id := int(step.GetCapabilityIndex()); id < len(s.adapterTimeouts) && s.adapterTimeouts[id] > 0 {
			timeout = int64(s.adapterTimeouts[id])
		} else if s.opTimeout > 0 {
			timeout = int64(s.opTimeout)
		}
	}
	var deadline int64
	if timeout > 0 && s.clock != nil {
		deadline = s.clock.Mono() + timeout
	}
	// The first op of a journey is due at the scheduler's intended arrival.
	// Later ops are due when the journey reaches them: the steps run one
	// after another, so there is no coordinated omission inside a journey,
	// and measuring them from the arrival would fold every earlier step's
	// time into each later step's latency.
	opIntended := s.intended
	later := s.opsStarted && s.clock != nil
	if later {
		opIntended = s.clock.Mono()
	}
	s.opsStarted = true
	s.opID++
	req := port.ExecuteRequest{
		SessionKey:   s.sessionKey,
		OpID:         s.opID,
		Kind:         step.Kind,
		AdapterID:    step.GetCapabilityIndex(),
		Payload:      s.capture,
		DeadlineMono: deadline,
		Captures:     s.captureRules(step.CaptureIndexes),
		Clock:        s.clock,
		IntendedMono: opIntended,
	}
	var (
		out *adapterv1.Outcome
		err error
	)
	if s.adapter == nil {
		res, err := s.fail(0, detailAdapter)
		return res, err, true
	}
	callCtx := s.ctx
	if timeout > 0 {
		parent := s.ctx
		if parent == nil {
			parent = context.Background()
		}
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(parent, time.Duration(timeout))
		defer cancel()
	}
	// opmeta carries the step to the run's adapter wrapper (request spans)
	// and collects the bytes the adapter reports for this op.
	meta := &opmeta.Op{Step: step}
	if callCtx != nil {
		callCtx = opmeta.With(callCtx, meta)
	}
	// An op handed to the adapter while the run was live is sent: if the
	// run's hard end cuts it off, it is still recorded (CutOffClass) so
	// the request does not vanish from the counts.
	var sentAt int64
	if s.clock != nil && (s.ctx == nil || s.ctx.Err() == nil) {
		sentAt = s.clock.Mono()
	}
	if stream {
		out, err = s.adapter.Stream(callCtx, step.Opcode, req)
	} else {
		out, err = s.adapter.Execute(callCtx, req)
	}
	if s.ctx != nil && err == nil && timedOutAtRunEnd(callCtx, s.ctx, out) {
		<-s.ctx.Done()
	}
	// An op that answers a request an earlier op sent (a ws_receive after
	// its ws_send) is due when that request went out: the target was at
	// work from then on, and a journey slow to reach the op must not take
	// that time off the target's latency.
	if r := meta.Requested(); later && r > 0 && r < opIntended {
		opIntended = r
	}
	if s.ctx != nil && s.ctx.Err() != nil {
		switch {
		case completedOK(out, err):
			// The answer arrived as the run ended: it is a measured
			// request like any other, not a cut-off one.
			s.noteAnswer(step, out)
			s.emit(s.okSample(opIntended, out, meta, step))
		case sentAt > 0 && s.runCtx != nil && s.runCtx.Err() != nil:
			s.emit(cutOffSample(opIntended, sentAt, s.clock.Mono(), s.firstSample(), out, meta, step))
		}
		res, aerr := s.abort()
		return res, aerr, true
	}
	if err != nil {
		class := uint32(0)
		if step.FailureClass != 0 {
			class = step.FailureClass
		}
		res, ferr := s.fail(class, detailAdapter)
		return res, ferr, true
	}
	if out == nil {
		out = okOutcome
	}
	s.outcome = out
	sample := OpSample{
		Intended:       opIntended,
		FirstOfJourney: s.firstSample(),
		Dispatched:     out.DispatchTimeUnixNano,
		FirstByte:      out.FirstByteTimeUnixNano,
		Completed:      out.CompleteTimeUnixNano,
		OK:             out.Status == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK,
		Tolerated:      out.Status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK && step.FailureClass == 0,
		ErrorClass:     errorClass(out),
		NativeCode:     out.NativeCode,
		MetricID:       plantoken.StepMetricID(step),
		PlanStep:       step,
	}
	sample.BytesSent, sample.BytesRecv = opBytes(meta, out)
	sample.MsgsSent, sample.MsgsRecv = meta.Messages()
	sample.MsgsUnconfirmed = meta.Unconfirmed()
	sample.Unrecognised = meta.Unrecognised()
	if len(out.PhasesNano) > 0 {
		sample.Phases = opmeta.PhasesFrom(out.PhasesNano)
	}
	s.noteAnswer(step, out)
	s.emit(sample)
	if out.Status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK && step.FailureClass != 0 {
		res, ferr := s.fail(step.FailureClass, detailAdapter)
		return res, ferr, true
	}
	// An op step's captures fill their slots from this outcome, the same
	// way a bind step does, so a login step can capture its token.
	if out.Status == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK && len(step.CaptureIndexes) > 0 && s.plan != nil {
		// One response, read once for all of its captures.
		doc := newCapDoc(out.CapturesJson)
		for _, id := range step.CaptureIndexes {
			if int(id) >= len(s.plan.Captures) || s.plan.Captures[id] == nil {
				res, ferr := s.fail(0, detailBind)
				return res, ferr, true
			}
			c := s.plan.Captures[id]
			val, ok := doc.apply(c)
			if !ok {
				res, ferr := s.fail(0, detailCaptureMissing)
				return res, ferr, true
			}
			if len(val) > s.limit {
				res, ferr := s.fail(0, detailCapture)
				return res, ferr, true
			}
			if int(c.TargetSlot) >= len(s.slots) {
				res, ferr := s.fail(0, detailRange)
				return res, ferr, true
			}
			s.slots[c.TargetSlot] = val
		}
	}
	return Result{}, nil, false
}

func (s *Session) correlationKey(step *planv1.Step) (string, bool, bool) {
	if step.Kind != "" {
		return step.Kind, false, true
	}
	if idx, ok := exprIndex(plantoken.StepKeyExprID(step), s.plan); ok {
		str, budget, ok := s.evalString(idx)
		return str, budget, ok
	}
	if idx, ok := exprIndex(plantoken.StepExprID(step), s.plan); ok {
		str, budget, ok := s.evalString(idx)
		return str, budget, ok
	}
	if int(step.HandleSlot) < len(s.slots) {
		return s.slots[step.HandleSlot], false, true
	}
	return "", false, false
}

// spawn starts a child at TargetStepIndex. Its join policy is saved on the
// frame.
// Slots are copied once. The child borrows a pooled session.
//
//go:noinline
func (s *Session) spawn(step *planv1.Step) bool {
	pool := s.pool
	if pool == nil {
		return false
	}
	if s.group == nil {
		s.group = newForkGroup(s.ctx)
	}
	group := s.group
	if step.GetFailOnBranchFailure() {
		group.abortOnFailure()
	}
	child := pool.Get()
	copy(child.slots, s.slots)
	child.plan = s.plan
	child.clock = s.clock
	child.adapter = s.adapter
	child.corr = s.corr
	child.ctx = group.ctx
	child.runCtx = s.runCtx
	child.pool = pool
	child.sessionKey = s.sessionKey
	child.secrets = s.secrets
	child.opTimeout = s.opTimeout
	child.adapterTimeouts = s.adapterTimeouts
	child.seed = s.seed
	child.shard = s.shard
	child.arrival = s.arrival
	child.limit = s.limit
	child.debug = s.debug
	child.onOp, child.onCheck = s.onOp, s.onCheck
	// A branch's ops are due when the fork starts them.
	if s.clock != nil {
		child.intended = s.clock.Mono()
	}
	child.opsStarted = true
	child.forked = true
	// The branch's requests come after the ones so far: its answers settle
	// what those left open.
	child.unanswered, s.unanswered = s.unanswered, false
	child.ensureCapture(child.limit)
	frame := &forkFrame{
		sess:   child,
		group:  group,
		done:   make(chan struct{}),
		policy: joinPolicy(step),
	}
	s.forks = append(s.forks, frame)
	go child.runChild(frame, step.TargetStepIndex)
	return true
}

//go:noinline
func (s *Session) runChild(frame *forkFrame, pc uint32) {
	res, err := s.dispatch(pc)
	frame.status = res.Status
	frame.class = res.FailureClass
	frame.err = err
	if err != nil || res.Status == StatusFailed {
		frame.group.branchFailed()
	}
	close(frame.done)
}

// joinPolicy is a FORK's or JOIN's policy as the fork frames keep it: 1
// fails the journey when a branch failed (fail_on_branch_failure), 0 waits
// for every branch and ignores failed ones.
func joinPolicy(step *planv1.Step) uint32 {
	if step.GetFailOnBranchFailure() {
		return 1
	}
	return 0
}

func (s *Session) join(joinPolicy uint32) (Status, uint32, error, bool) {
	// JOIN's abort policy applies to branches still running too: a failure
	// among them cancels the rest rather than wait them out.
	if joinPolicy == 1 && s.group != nil {
		s.group.abortOnFailure()
	}
	aborted, failed, class, saved, err := s.waitForks()
	// JOIN's own policy wins when it is non-zero. A zero join policy falls
	// back to the policy saved on FORK so either instruction can carry it.
	policy := joinPolicy
	if policy == 0 {
		policy = saved
	}
	if err != nil {
		return StatusFailed, class, err, true
	}
	if aborted || (s.ctx != nil && s.ctx.Err() != nil) {
		return StatusAborted, 0, nil, true
	}
	if policy == 1 && failed {
		return StatusFailed, class, nil, true
	}
	return "", 0, nil, false
}

func (s *Session) waitForks() (aborted bool, failed bool, class uint32, saved uint32, err error) {
	for _, f := range s.forks {
		if f == nil {
			continue
		}
		if saved == 0 {
			saved = f.policy
		}
		if f.done != nil {
			<-f.done
		}
		if f.err != nil && err == nil {
			err = f.err
		}
		switch f.status {
		case StatusAborted:
			aborted = true
		case StatusFailed:
			failed = true
			if class == 0 {
				class = f.class
			}
		}
		if f.sess != nil {
			// Keep the branch's measurements before its session is recycled.
			s.samples = append(s.samples, f.sess.samples...)
			s.checks = append(s.checks, f.sess.checks...)
			s.cutAwaiting = s.cutAwaiting || f.sess.cutAwaiting
			s.unanswered = s.unanswered || f.sess.unanswered
			if s.pool != nil {
				s.pool.Put(f.sess)
			}
			f.sess = nil
		}
	}
	for i := range s.forks {
		s.forks[i] = nil
	}
	s.forks = s.forks[:0]
	if g := s.group; g != nil {
		// Branches the group cut stopped as aborted, but the run did not
		// abort them: the journey failed, which join or finish reports.
		if g.cut() {
			aborted = false
		}
		g.cancel(context.Canceled)
		s.group = nil
	}
	return aborted, failed, class, saved, err
}

// firstSample reports whether the op being recorded is the one the scheduler
// dispatched: the first op of a journey that is not a forked branch. It is
// true once per journey.
func (s *Session) firstSample() bool {
	if s.forked || s.firstDone {
		return false
	}
	s.firstDone = true
	return true
}

// noteAnswer keeps whether the last request got an answer
// (Result.Unanswered). An op that never left the generator, and a message
// sent or a stream closed, which wait for no reply, leave it as it was.
func (s *Session) noteAnswer(step *planv1.Step, out *adapterv1.Outcome) {
	if out.GetStatus() == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		oneWay := step.Opcode == planv1.Opcode_OPCODE_STREAM_SEND || step.Opcode == planv1.Opcode_OPCODE_STREAM_CLOSE ||
			step.Kind == "ws_send" || step.Kind == "ws_close"
		s.unanswered = s.unanswered && oneWay
		return
	}
	// An out-of-process adapter may name a class of its own.
	class := errorClass(out)
	switch {
	case out.GetStatus() == adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, opmeta.Unanswered(class):
		s.unanswered = true
	case !opmeta.NeverSent(class):
		s.unanswered = false
	}
}

// emit hands an op's sample to the run as it completes (Request.OnOp), or
// keeps it for the Result.
func (s *Session) emit(op OpSample) {
	if s.onOp != nil {
		s.onOp(op)
		return
	}
	s.samples = append(s.samples, op)
}

func (s *Session) pushTrace(pc uint32, step *planv1.Step) {
	var file string
	var line, col uint32
	if s.plan != nil {
		for _, e := range s.plan.SourceMap {
			if e != nil && e.StepIndex == pc {
				file = e.File
				line = e.Line
				col = e.Column
				break
			}
		}
	}
	s.trace = append(s.trace, StepTrace{
		PC:     pc,
		Opcode: step.Opcode,
		File:   file,
		Line:   line,
		Column: col,
	})
}

func (s *Session) noteDetail(detail string) {
	s.detail = detail
	if s.debug && len(s.trace) > 0 {
		s.trace[len(s.trace)-1].Detail = detail
	}
}

// check evaluates a soft check: a false result, or an expression that
// cannot be evaluated, is recorded as a failed check and the journey goes on.
func (s *Session) check(name string, step *planv1.Step) {
	pass := false
	if idx, ok := exprIndex(plantoken.StepExprID(step), s.plan); ok {
		if val, _, err := s.eval(idx); err == nil {
			pass = truthy(val)
		}
	}
	c := CheckSample{Name: name, Pass: pass}
	if s.onCheck != nil {
		s.onCheck(c)
		return
	}
	s.checks = append(s.checks, c)
}

func (s *Session) fail(class uint32, detail string) (Result, error) {
	s.noteDetail(detail)
	return s.finish(StatusFailed, class)
}

func (s *Session) abort() (Result, error) {
	s.noteDetail("aborted")
	return s.finish(StatusAborted, 0)
}

func (s *Session) finish(status Status, class uint32) (Result, error) {
	if len(s.forks) > 0 {
		// A session that fails with branches still out under the abort
		// policy stops them; under wait they run to their end.
		if status == StatusFailed && s.group != nil && s.group.abort.Load() {
			s.group.cancel(errForkerFailed)
		}
		s.waitForks()
	}
	return s.build(status, class), nil
}

func (s *Session) build(status Status, class uint32) Result {
	res := Result{Status: status, FailureClass: class, Steps: s.steps, CutAwaiting: s.cutAwaiting, Unanswered: s.unanswered}
	if len(s.samples) > 0 {
		res.Ops = append([]OpSample(nil), s.samples...)
	}
	if status == StatusFailed {
		res.Reason = s.detail
		res.FailPC = s.failPC
	}
	if len(s.checks) > 0 {
		res.Checks = append([]CheckSample(nil), s.checks...)
	}
	if !s.debug {
		return res
	}
	if len(s.trace) > 0 {
		res.Trace = append([]StepTrace(nil), s.trace...)
	}
	if len(s.slots) > 0 {
		res.Slots = append([]string(nil), s.slots...)
	}
	return res
}

// completedOK reports whether the adapter returned a complete successful
// outcome: the target answered, whatever happened to the run's context
// meanwhile.
func completedOK(out *adapterv1.Outcome, err error) bool {
	return err == nil && out != nil && out.GetStatus() == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK && out.GetCompleteTimeUnixNano() > 0
}

// okSample is the sample of a successful op whose context ended as it
// completed.
func (s *Session) okSample(intended int64, out *adapterv1.Outcome, meta *opmeta.Op, step *planv1.Step) OpSample {
	op := OpSample{
		Intended:       intended,
		FirstOfJourney: s.firstSample(),
		Dispatched:     out.DispatchTimeUnixNano,
		FirstByte:      out.FirstByteTimeUnixNano,
		Completed:      out.CompleteTimeUnixNano,
		OK:             true,
		NativeCode:     out.NativeCode,
		MetricID:       plantoken.StepMetricID(step),
		PlanStep:       step,
	}
	op.BytesSent, op.BytesRecv = opBytes(meta, out)
	op.MsgsSent, op.MsgsRecv = meta.Messages()
	if len(out.PhasesNano) > 0 {
		op.Phases = opmeta.PhasesFrom(out.PhasesNano)
	}
	return op
}

// runEndSlack is how long before the run's deadline an answer to that
// deadline can still come from a server that was sent it. gRPC sends the time
// left, rounded up, when the call starts, so a server acts on it no earlier
// than this side by the clock (20,000 streams: never before the deadline, up
// to 1.4 ms before this side's timer fired); the slack is for servers whose
// timers are coarser.
const runEndSlack = 5 * time.Millisecond

// grpcDeadlineExceeded is the gRPC status code DEADLINE_EXCEEDED.
const grpcDeadlineExceeded = 4

// timedOutAtRunEnd reports whether out is a timeout that is really the end
// of the run. An op without an earlier deadline of its own inherits the
// run's, and gRPC sends it to the server, which can answer
// DEADLINE_EXCEEDED just before this side's context ends: the op would then
// be recorded as a request that timed out, and its journey as failed,
// rather than as cut off. Only the gRPC adapters need this (their outcome
// carries that code): the others time out when their own context ends. A
// DEADLINE_EXCEEDED any earlier is the server's own answer.
func timedOutAtRunEnd(call, run context.Context, out *adapterv1.Outcome) bool {
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT || out.GetNativeCode() != grpcDeadlineExceeded {
		return false
	}
	end, ok := run.Deadline()
	if !ok || time.Until(end) > runEndSlack {
		return false
	}
	own, ok := call.Deadline()
	return ok && !own.Before(end)
}

// cutOffSample is the sample of an op the run's end cut off after it was
// sent at sentAt: failed, class CutOffClass, completed when the cut reached
// it. A partial outcome's send time is kept when the adapter returned one,
// and so are the bytes and messages it reported up to the cut.
func cutOffSample(intended, sentAt, now int64, first bool, out *adapterv1.Outcome, meta *opmeta.Op, step *planv1.Step) OpSample {
	op := OpSample{
		Intended:       intended,
		FirstOfJourney: first,
		Dispatched:     sentAt,
		Completed:      max(now, sentAt),
		ErrorClass:     CutOffClass,
		MetricID:       plantoken.StepMetricID(step),
		PlanStep:       step,
	}
	if out != nil {
		if d := out.GetDispatchTimeUnixNano(); d > 0 && d <= op.Completed {
			op.Dispatched = d
		}
		op.FirstByte = out.GetFirstByteTimeUnixNano()
	}
	op.BytesSent, op.BytesRecv = opBytes(meta, out)
	op.MsgsSent, op.MsgsRecv = meta.Messages()
	return op
}

// errorClass names why an op failed: the adapter's class, or its status
// token. An outcome with no status is a fault of the adapter that sent it
// and is classed status_unspecified whatever class the adapter set, as
// the host classes it.
func errorClass(out *adapterv1.Outcome) string {
	switch out.Status {
	case adapterv1.OutcomeStatus_OUTCOME_STATUS_OK:
		return ""
	case adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED:
		return port.StatusUnspecifiedClass
	}
	if c := out.GetErrorClass(); c != "" {
		return c
	}
	return plantoken.OutcomeStatusToken(out.Status)
}

// opBytes is an op's bytes: what the adapter reported through
// opmeta.AddBytes, or, for a direction it reported nothing there, the
// Outcome's own fields (out-of-process adapters cannot reach opmeta).
func opBytes(meta *opmeta.Op, out *adapterv1.Outcome) (sent, recv int64) {
	sent, recv = meta.Bytes()
	if sent == 0 {
		sent = max(out.GetBytesSent(), 0)
	}
	if recv == 0 {
		recv = max(out.GetBytesReceived(), 0)
	}
	return sent, recv
}
