package acceptanceprovider

import (
	"context"
	"path/filepath"

	"encoding/json"
	"errors"
	cas "github.com/openabstractions/abstraction-cas/go"
	identity "github.com/openabstractions/abstraction-identity"
	"maps"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// ErrNoSuccessor is an operation whose accepted arguments the provider can
// no longer read, or one a successor cannot be submitted for: migrated
// legacy work and set members.
var ErrNoSuccessor = errors.New("acceptance: the operation's arguments cannot be submitted again")

// Successor submits op's accepted arguments again as a new operation in
// op's owner scope, under the subject that owned op, with a fresh key in
// the current epoch. The new record carries op's submission extensions and
// extra, which the kind's runtime writes itself and no caller can set.
// It answers the acceptance result; a refusal
// of the kind's admission is that result's outcome. Call it only after
// Decide allowed the call.
func (v *KindView) Successor(op string, extra map[string]json.RawMessage) (api.AcceptanceResult, error) {
	p := v.bound.provider
	ctx := v.bound.callContext()
	p.subjectsMu.RLock()
	record, found := p.subjects[op]
	p.subjectsMu.RUnlock()
	if !found {
		return api.AcceptanceResult{}, ErrNoSuccessor
	}
	j, err := p.indexedJournal(op, record)
	if err != nil {
		return api.AcceptanceResult{}, err
	}
	if j.Arguments == nil || j.Origin != "" || j.Set != "" {
		return api.AcceptanceResult{}, ErrNoSuccessor
	}
	// The owner's rule decides again now: a removed or denied app gets no
	// new work through another caller's click.
	if p.standing.decide != nil && j.Subject != nil {
		refusal, err := p.standing.decide(ctx, *j.Subject, j.Arguments.Kind)
		if err != nil || ctx.Err() != nil {
			return outcome(api.AcceptanceOutcomeUnavailable, "owner's rule unavailable"), nil
		}
		if refusal != "" {
			return outcome(api.AcceptanceOutcomeForbidden, "owner's rule refuses"), nil
		}
	}
	s := *j.Arguments
	s.Spec = append([]byte(nil), s.Spec...)
	// One key per predecessor: a repeated or concurrent press answers the
	// same receipt. A successor that ends is the predecessor of the
	// next try.
	s.Identity = api.RequestIdentity{Key: "restart-" + op, HistoryEpoch: p.config.Epoch}
	extensions := maps.Clone(j.Extensions)
	if extensions == nil {
		extensions = map[string]json.RawMessage{}
	}
	maps.Copy(extensions, extra)
	b := &bound{provider: p, scope: j.Scope, binding: Binding{Scope: j.Scope, Subject: j.Subject, Origin: j.SubjectOrigin, Evidence: j.SubjectEvidence}}
	return b.resolve(s.Identity, &s, storedLabel{text: j.Label, derived: j.LabelDerived, extensions: extensions})
}

// Store is the provider's job store, for a kind operator that reads its
// ended records and the files they name. Call it only after Decide allowed
// the call.
func (v *KindView) Store() job.Store {
	return v.bound.provider.store
}

// PartialKeeper is an executor whose ended operations keep their partial
// for the person to continue or delete. Collection passes leave such a
// partial, and a record whose partial remains is never retired.
// DiscardEndedPartial still removes it on request.
type PartialKeeper interface {
	KeepsPartial(*job.Record) bool
}

// Owner is the subject the provider authenticated for op's submission, nil
// when it has none. Call it only after Decide allowed the call.
func (v *KindView) Owner(op string) *AuthenticatedSubject {
	subject, found, err := v.bound.provider.executionSubjectForOperation(op, "")
	if err != nil || !found {
		return nil
	}
	return subject
}

// SuccessorSet submits a group's members again as one new group in their
// owner's scope, member i with extra[i], which the kind's
// runtime writes itself. Each member's key names its predecessor, so a
// repeated call answers the same set. Every member must share one owner and
// be a plain group member, without parent or dependencies. Call it only
// after Decide allowed the call.
func (v *KindView) SuccessorSet(ops []string, extra []map[string]json.RawMessage) (api.SetAcceptance, error) {
	p := v.bound.provider
	ctx := v.bound.callContext()
	if len(ops) == 0 || len(ops) > MaxSetMembers || len(extra) != len(ops) {
		return api.SetAcceptance{}, ErrNoSuccessor
	}
	var (
		first *journal
		label string
		set   api.JobSet
	)
	for _, op := range ops {
		p.subjectsMu.RLock()
		record, found := p.subjects[op]
		p.subjectsMu.RUnlock()
		if !found {
			return api.SetAcceptance{}, ErrNoSuccessor
		}
		j, err := p.indexedJournal(op, record)
		if err != nil {
			return api.SetAcceptance{}, err
		}
		if j.Arguments == nil || j.Origin != "" || j.Parent != "" || len(j.After) != 0 {
			return api.SetAcceptance{}, ErrNoSuccessor
		}
		if first == nil {
			first = j
			label = j.Label
			if j.Set != "" {
				if raw, err := cas.Read(filepath.Join(p.setsDir(), j.Set)); err == nil {
					var sj setJournal
					if json.Unmarshal(raw, &sj) == nil && sj.Label != "" {
						label = sj.Label
					}
				}
			}
		} else if j.Scope != first.Scope || !sameSubject(j.Subject, first.Subject) {
			return api.SetAcceptance{}, ErrNoSuccessor
		}
		s := *j.Arguments
		s.Spec = append([]byte(nil), s.Spec...)
		s.Identity = api.RequestIdentity{Key: "restart-" + op, HistoryEpoch: p.config.Epoch}
		set.Members = append(set.Members, api.SetMember{Submission: s})
	}
	if p.standing.decide != nil && first.Subject != nil {
		refusal, err := p.standing.decide(ctx, *first.Subject, first.Arguments.Kind)
		if err != nil || ctx.Err() != nil {
			return setOutcome(api.AcceptanceOutcomeUnavailable, "owner's rule unavailable"), nil
		}
		if refusal != "" {
			return setOutcome(api.AcceptanceOutcomeForbidden, "owner's rule refuses"), nil
		}
	}
	set.Group = len(ops) > 1
	set.Label = label
	b := &bound{provider: p, scope: first.Scope, binding: Binding{Scope: first.Scope, Subject: first.Subject, Origin: first.SubjectOrigin, Evidence: first.SubjectEvidence}, ctx: v.bound.ctx, memberExtensions: extra}
	return b.submitSet(set, "", nil)
}

func sameSubject(a, b *AuthenticatedSubject) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// WithContext is the view for one call: the decisions and submissions it
// makes take ctx's deadline and end when the caller goes.
func (v *KindView) WithContext(ctx context.Context) *KindView {
	if v == nil || ctx == nil {
		return v
	}
	b := *v.bound
	b.ctx = func() context.Context { return ctx }
	c := *v
	c.bound = &b
	return &c
}

// Peer is the bound peer of the call, nil outside a local binding.
func (v *KindView) Peer() *identity.Peer {
	if v == nil || v.bound == nil {
		return nil
	}
	return v.bound.binding.Peer
}

// Context is the serving call's context: it ends at the caller's deadline
// or close.
func (v *KindView) Context() context.Context {
	b := &bound{}
	if v != nil && v.bound != nil {
		b = v.bound
	}
	return b.callContext()
}

// Caller is the subject this connection authenticated, nil when none.
func (v *KindView) Caller() *AuthenticatedSubject {
	if v == nil || v.bound == nil {
		return nil
	}
	return v.bound.binding.Subject
}

// Label is the label op's submission carries, "" when none can be read.
func (v *KindView) Label(op string) string {
	p := v.bound.provider
	p.subjectsMu.RLock()
	record, found := p.subjects[op]
	p.subjectsMu.RUnlock()
	if !found {
		return ""
	}
	j, err := p.indexedJournal(op, record)
	if err != nil || j == nil {
		return ""
	}
	return j.Label
}

// SubmitSuccessor submits op's accepted arguments again for the provider's
// own runtime, as Successor does for a person's click: one new operation in
// op's owner scope, under the subject that owned op, after the owner's rule
// decides again. A member of a set is submitted as a set of one. It answers
// the new operation's id; a repeated call answers the same operation.
func (p *Provider) SubmitSuccessor(ctx context.Context, op string, extra map[string]json.RawMessage) (string, api.AcceptanceOutcome, error) {
	v := &KindView{bound: &bound{provider: p, ctx: func() context.Context { return ctx }}}
	one, err := v.Successor(op, extra)
	if err == nil {
		if one.Outcome != api.AcceptanceOutcomeAccepted || one.Receipt == nil {
			return "", one.Outcome, nil
		}
		return one.Receipt.OperationID, one.Outcome, nil
	}
	if !errors.Is(err, ErrNoSuccessor) {
		return "", api.AcceptanceOutcomeUnavailable, err
	}
	set, err := v.SuccessorSet([]string{op}, []map[string]json.RawMessage{extra})
	if err != nil {
		return "", api.AcceptanceOutcomeUnavailable, err
	}
	if set.Outcome != api.AcceptanceOutcomeAccepted || len(set.Receipts) == 0 {
		return "", set.Outcome, nil
	}
	return set.Receipts[0].OperationID, set.Outcome, nil
}

// OperationProgram names the program of the subject that owns op, as the
// provider authenticated it at acceptance; false when op has none.
func (p *Provider) OperationProgram(op string) (string, bool) {
	subject, found, err := p.executionSubjectForOperation(op, "")
	if err != nil || !found || subject == nil || subject.Program == "" {
		return "", false
	}
	return subject.Program, true
}
