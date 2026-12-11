package acceptanceprovider

import (
	"encoding/json"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// A KindOperatorServer is an executor that serves its kind's account-wide
// operator service on this provider's endpoint, beside the job services,
// such as abstraction.download/operator@1 (abstraction-download DL-O1). The
// provider builds one KindView per connection; the service asks it for every
// call's decision before reading anything.
type KindOperatorServer interface {
	KindOperatorContract() string
	KindOperatorService(view *KindView) api.ServedService
}

// KindDecision is the method policy's answer for one call.
type KindDecision int

const (
	// KindForbidden is an evaluated refusal, or no configured decision.
	KindForbidden KindDecision = iota
	// KindAllowed lets the call read or change what its rule names.
	KindAllowed
	// KindUnavailable is a decision that could not be obtained; the call
	// reads and changes nothing.
	KindUnavailable
)

// KindView is a kind operator service's access to the provider for one
// connection: each call's decision, the units of work with their records and
// owners, and an operation's reach.
type KindView struct {
	bound    *bound
	permit   permitFunc
	decided  bool
	contract string
}

func (p *Provider) kindService(b *bound, permit permitFunc, decided bool) api.ServedService {
	server, ok := p.executor.(KindOperatorServer)
	if !ok {
		return nil
	}
	return server.KindOperatorService(&KindView{bound: b, permit: permit, decided: decided, contract: server.KindOperatorContract()})
}

// Decide asks the connection's method policy for method of the kind's
// operator service, on every call with no cached permit. Without a
// configured decision every call is forbidden.
func (v *KindView) Decide(method string) KindDecision {
	if v == nil || !v.decided || v.permit == nil {
		return KindForbidden
	}
	switch v.permit(v.contract, method, "") {
	case accessAllowed:
		return KindAllowed
	case accessUnavailable:
		return KindUnavailable
	}
	return KindForbidden
}

// KindNode is one operation of a unit: its snapshot as an app observes it,
// the record the provider holds, and its depth.
type KindNode struct {
	Snapshot api.OperationSnapshot
	Record   *job.Record
	Depth    int64
}

// KindUnit is one unit of work (JOB-Y10) with its nodes, depth first, and
// the subject the provider authenticated for its head, nil when none.
type KindUnit struct {
	Unit  api.WorkUnit
	Nodes []KindNode
	Owner *AuthenticatedSubject
}

// KindPage is one page of a kind's listing of units.
type KindPage[R any] struct {
	Outcome  api.InventoryOutcome
	Rows     []R
	Next     string
	Complete bool
}

// ListKindUnits lists every scope's units under the job's own rules for
// ListAccountUnits: its limit, sessions, replay, gap and the 256-record read
// budget (JOB-Y10). The cursor is bound to the caller and to this kind's
// listing. row turns a unit into the kind's row, or leaves it out; a unit
// left out still counts against the budget, and an empty page that scanned
// records still advances. Call it only after Decide allowed the call.
func ListKindUnits[R any](v *KindView, cursor string, limit int64, row func(KindUnit) (R, bool)) KindPage[R] {
	page := KindPage[R]{Outcome: api.InventoryOutcomePage, Rows: []R{}}
	b := v.bound
	outcome, replay := b.scanUnits(v.contract, cursor, limit, func(u accountUnit, unit api.WorkUnit, nodes []api.TreeNode, records []*job.Record) (int, bool, error) {
		k := KindUnit{Unit: unit, Nodes: make([]KindNode, len(nodes))}
		for i, n := range nodes {
			k.Nodes[i] = KindNode{Snapshot: n.Snapshot, Record: records[i], Depth: n.Depth}
		}
		if subject, found, err := b.provider.executionSubjectForOperation(u.head, ""); err == nil && found {
			k.Owner = subject
		}
		r, keep := row(k)
		if !keep {
			return 0, false, nil
		}
		page.Rows = append(page.Rows, r)
		return 0, true, nil
	}, func(next string, complete bool) any {
		page.Next, page.Complete = next, complete
		return page
	})
	switch {
	case replay != nil:
		var cached KindPage[R]
		if err := json.Unmarshal(replay, &cached); err != nil {
			return KindPage[R]{Outcome: api.InventoryOutcomeUnavailable, Rows: []R{}}
		}
		return cached
	case outcome != api.InventoryOutcomePage:
		return KindPage[R]{Outcome: outcome, Rows: []R{}}
	}
	return page
}

// Reach is the operations an operator action on op reaches: op, its
// descendants, and for a group member the group's members with theirs,
// within one unit (JOB-Y8, JOB-Y9). held is false when the provider holds
// no operation op. Call it only after Decide allowed the call.
func (v *KindView) Reach(op string) (records []*job.Record, held bool) {
	p := v.bound.provider
	p.subjectsMu.RLock()
	_, held = p.subjects[op]
	p.subjectsMu.RUnlock()
	if !held {
		return nil, false
	}
	reached, err := p.intentReach(op)
	if err != nil {
		return nil, true
	}
	return reached, true
}

// KindOperatorFor serves the executor's kind operator service to a caller
// bound as binding, with decide answering each of its methods: for a host
// that composes its own boundary, and for tests through generated clients.
// It is nil when the executor serves none.
func (p *Provider) KindOperatorFor(binding Binding, decide func(method string) KindDecision) api.ServedService {
	if binding.valid() != nil {
		binding = Binding{}
	}
	permit := func(_, method, _ string) access {
		switch decide(method) {
		case KindAllowed:
			return accessAllowed
		case KindUnavailable:
			return accessUnavailable
		}
		return accessDenied
	}
	return p.kindService(&bound{provider: p, scope: boundScope(binding.Scope), binding: binding}, permit, true)
}
