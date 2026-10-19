package acceptanceprovider

import (
	"errors"
	"slices"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// PauseHonourer is an optional part of an Executor: whether its runner
// honours pause intent on operations of kind, stopping the work, keeping its
// progress and taking it up again on run intent (JOB-I8, JOB-I10). The job
// operator records pause and run only on operations whose kind it declares
// (JOB-A21). An executor without it declares no kind.
type PauseHonourer interface {
	HonoursPause(kind string) bool
}

// pausedWaiting is the waiting word of a live job with pause intent (JOB-A21).
const pausedWaiting = "intent:paused"

// honoursPause reports whether this provider's executor declares that it
// honours pause on kind.
func (p *Provider) honoursPause(kind string) bool {
	h, ok := p.executor.(PauseHonourer)
	return ok && h.HonoursPause(kind)
}

// PauseOperation records pause intent across the operation's unit (JOB-A21),
// decided by abstraction.job/acceptance.cancel on every call before any
// record is read.
func (h methodOperator) PauseOperation(operationID string) (api.OperatorIntent, error) {
	return h.intend("PauseOperation", operationID, job.WantPause)
}

// ResumeOperation records run intent across the operation's unit (JOB-A21),
// decided as PauseOperation is.
func (h methodOperator) ResumeOperation(operationID string) (api.OperatorIntent, error) {
	return h.intend("ResumeOperation", operationID, job.WantRun)
}

func (h methodOperator) intend(method, operationID string, want job.Want) (api.OperatorIntent, error) {
	if !validOperationID(operationID) {
		return api.OperatorIntent{Outcome: api.OperatorIntentOutcomeInvalid}, nil
	}
	switch h.grant(method) {
	case accessAllowed:
		return api.OperatorIntent{Outcome: h.bound.intendOperation(operationID, want)}, nil
	case accessUnavailable:
		return api.OperatorIntent{Outcome: api.OperatorIntentOutcomeUnavailable}, nil
	}
	return api.OperatorIntent{Outcome: api.OperatorIntentOutcomeForbidden}, nil
}

// intentReach reads op and what Cancel reaches from it (JOB-Y9): its
// descendants, and for a group member every member of the group with theirs.
// The relations keep it within one caller's unit (JOB-Y8).
func (p *Provider) intentReach(op string) ([]*job.Record, error) {
	first, err := p.loadOperationRecord(op)
	if err != nil {
		return nil, err
	}
	visited := map[string]bool{}
	var reached []*job.Record
	var walk func(string, *job.Record)
	walk = func(id string, r *job.Record) {
		if visited[id] || len(visited) >= 4*MaxTreeNodes {
			return
		}
		visited[id] = true
		if r == nil {
			var err error
			if r, err = p.loadOperationRecord(id); err != nil {
				return
			}
		}
		reached = append(reached, r)
		p.subjectsMu.RLock()
		children := slices.Clone(p.children[id])
		p.subjectsMu.RUnlock()
		for _, c := range children {
			walk(c, nil)
		}
		if gid := r.GroupID(); gid != "" {
			if g, err := p.readGroup(gid); err == nil {
				for _, m := range g.Members {
					walk(m, nil)
				}
			}
		}
	}
	walk(op, first)
	return reached, nil
}

// intendOperation records want (pause or run) on every unfinished operation
// in op's reach whose kind honours pause, naming the caller's scope as the
// intent's author [JOB-A21]. A cancel intent anywhere in reach is kept and
// nothing is recorded.
func (b *bound) intendOperation(op string, want job.Want) api.OperatorIntentOutcome {
	p := b.provider
	reached, err := p.intentReach(op)
	switch {
	case errors.Is(err, job.ErrNotFound):
		return api.OperatorIntentOutcomeUnknown
	case err != nil:
		return api.OperatorIntentOutcomeUnavailable
	}
	var live []*job.Record
	for _, r := range reached {
		if !r.State.Terminal() {
			live = append(live, r)
		}
	}
	if len(live) == 0 {
		return api.OperatorIntentOutcomeAlreadyTerminal
	}
	for _, r := range live {
		if r.Wants() == job.WantCancel {
			return api.OperatorIntentOutcomeCancelRequested
		}
	}
	var honouring []*job.Record
	for _, r := range live {
		if p.honoursPause(r.Kind) {
			honouring = append(honouring, r)
		}
	}
	if len(honouring) == 0 {
		return api.OperatorIntentOutcomeUnsupported
	}
	from := job.WantRun
	if want == job.WantRun {
		from = job.WantPause
	}
	cancelled := false
	for _, r := range honouring {
		if r.Wants() == want {
			continue
		}
		_, err := p.store.ChangeIntent(r.ID, from, want, b.scope)
		switch {
		case err == nil, errors.Is(err, job.ErrTerminal):
			// One that ended meanwhile is history.
		case errors.Is(err, job.ErrConflict):
			// Another intent landed since the read. A cancel keeps it.
			if now, err := p.loadOperationRecord(r.ID); err == nil && now.Wants() == job.WantCancel {
				cancelled = true
			}
		default:
			return api.OperatorIntentOutcomeUnavailable
		}
	}
	if cancelled {
		return api.OperatorIntentOutcomeCancelRequested
	}
	return api.OperatorIntentOutcomeRequested
}
