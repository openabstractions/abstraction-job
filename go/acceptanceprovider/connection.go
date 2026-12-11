package acceptanceprovider

import (
	"context"
	"errors"
	"unicode/utf8"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// MaxFrameBytes includes base64 expansion of the bounded binary specification.
const MaxFrameBytes uint32 = 2 * MaxSpecBytes

// Authorizer derives a stable scope from receiving-side peer evidence and host
// policy. A process ID is not a restart-stable caller scope. Errors deny access;
// a nonempty scope returned alongside an error is never used.
type Authorizer func(*identity.Peer) (scope string, err error)

// BindingAuthorizer derives the accepted scope and execution subject from the
// same receiver-verified peer. A failed or invalid binding denies the call.
type BindingAuthorizer func(*identity.Peer) (Binding, error)

// MethodPolicy is a service-owned decision for a validated generated method.
// It receives bound caller evidence, never the runtime's ambient identity.
// Errors refuse the call; implementations must honor context cancellation.
// Nil retains the host Authorizer's explicitly configured access policy.
type MethodPolicy func(context.Context, *identity.Peer, string, string) error

// ErrPolicyUnavailable marks a MethodPolicy error meaning the decision could not
// be obtained. Submit, Reconcile, CancelWork, ObserveWork, ReadResult and
// ListWork then return unavailable with no state read or change [JOB-A9].
// GetHistoryWindow refuses. Any other error is an evaluated refusal.
var ErrPolicyUnavailable = errors.New("acceptance: policy decision unavailable")

type access int

const (
	accessDenied access = iota
	accessAllowed
	accessUnavailable
)

// permitFunc decides one generated method; kind is the submission's job kind
// for Submit and empty for every other method.
type permitFunc func(service, method, kind string) access

const offerDownloadKind = "download"

// OfferDownload serves the already authenticated ApplicationsOperator call
// through the local Job owner. A nil files slice reads the existing receipt;
// only a plan resolved by the caller's owning service may supply files.
func (provider *Provider) OfferDownload(ctx context.Context, call *listen.FramedCall, authorize BindingAuthorizer, policy MethodPolicy, key string, files []api.Submission) api.SetAcceptance {
	if provider == nil || call == nil || !call.Caller.Bound || authorize == nil || policy == nil {
		return setOutcome(api.AcceptanceOutcomeForbidden, "caller not authorized")
	}
	if key == "" || len(key) > 1024 || !utf8.ValidString(key) ||
		(files != nil && (len(files) == 0 || len(files) > MaxSetMembers)) {
		return setOutcome(api.AcceptanceOutcomeInvalid, "offer_changed")
	}
	peer, err := call.Peer()
	if err != nil {
		return setOutcome(api.AcceptanceOutcomeForbidden, "caller not authorized")
	}
	binding, err := authorize(peer)
	if err != nil || binding.Subject == nil || binding.Origin != "local" || binding.valid() != nil {
		return setOutcome(api.AcceptanceOutcomeForbidden, "caller not authorized")
	}
	binding.Peer = peer
	wait := call.WaitContext()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(wait, cancel)
	defer stop()
	method := "Reconcile"
	if files != nil {
		method = "Submit"
	}
	if wait.Err() != nil || ctx.Err() != nil {
		return setOutcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason)
	}
	if err := policy(policyContext(ctx, method, offerDownloadKind), peer, "abstraction.job/acceptance@1", method); err != nil {
		if errors.Is(err, ErrPolicyUnavailable) || ctx.Err() != nil {
			return setOutcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason)
		}
		reason := "caller not authorized"
		var detail interface{ PermissionRefusalReason() string }
		if errors.As(err, &detail) && detail.PermissionRefusalReason() != "" {
			reason = detail.PermissionRefusalReason()
		}
		return setOutcome(api.AcceptanceOutcomeForbidden, reason)
	}
	recheck := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := wait.Err(); err != nil {
			return err
		}
		return call.Recheck()
	}
	if recheck() != nil {
		return setOutcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason)
	}
	b := &bound{provider: provider, scope: binding.Scope, binding: binding, ctx: func() context.Context { return ctx }}
	if files != nil {
		return b.offerDownloadSet(key, files, recheck)
	}
	result := b.lookupOfferDownload(key)
	if recheck() != nil {
		return setOutcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason)
	}
	return result
}

type submitKindKey struct{}

// SubmitKind is the job kind of the submission a MethodPolicy or
// RemoteMethodPolicy is deciding Submit for, so that submission can be
// decided per kind (JOB-A13). It reports false for every other method.
func SubmitKind(ctx context.Context) (string, bool) {
	kind, ok := ctx.Value(submitKindKey{}).(string)
	return kind, ok
}

// policyContext carries the kind into the policy's context for Submit.
func policyContext(ctx context.Context, method, kind string) context.Context {
	if method != "Submit" {
		return ctx
	}
	return context.WithValue(ctx, submitKindKey{}, kind)
}

// HandleConnection owns one connection and serves one generated exchange after
// the shared Program identity binding. The host supplies listener lifecycle,
// authorization policy and provider configuration; this creates no daemon.
// Denied calls use the contract's forbidden responses and cannot mutate state.
func HandleConnection(ctx context.Context, conn listen.Conn, provider *Provider, authorize Authorizer) error {
	return HandleConnectionWithPolicy(ctx, conn, provider, authorize, nil)
}

// HandleConnectionWithPolicy adds method-level enforcement without changing the
// caller namespace. The generated dispatcher validates arguments before policy.
func HandleConnectionWithPolicy(ctx context.Context, conn listen.Conn, provider *Provider, authorize Authorizer, policy MethodPolicy) error {
	var binding BindingAuthorizer
	if authorize != nil {
		binding = func(peer *identity.Peer) (Binding, error) {
			scope, err := authorize(peer)
			return Binding{Scope: scope}, err
		}
	}
	return HandleConnectionWithBindingPolicy(ctx, conn, provider, binding, policy)
}

// HandleConnectionWithBindingPolicy retains the receiver-bound subject for
// new work while continuing to recheck method authorization for every call.
func HandleConnectionWithBindingPolicy(ctx context.Context, conn listen.Conn, provider *Provider, authorize BindingAuthorizer, policy MethodPolicy) error {
	if provider == nil {
		//unchecked: no provider can report a cleanup error to this caller.
		_ = conn.Close()
		return errors.New("acceptance: provider required")
	}
	call, err := listen.ReceiveFramed(ctx, conn, listen.Program, MaxFrameBytes)
	if err != nil {
		return err
	}
	//unchecked: the reply or receive error is primary; call cleanup has no
	// separate response channel after this exchange.
	defer call.Close()
	peer, err := call.Peer()
	if err != nil {
		return err
	}
	binding := Binding{}
	if authorize != nil {
		if selected, err := authorize(peer); err == nil && selected.valid() == nil {
			binding = selected
			if binding.Origin == "local" {
				binding.Peer = peer
			}
		}
	}
	// Recheck after host policy, before any admission/seal or cancellation mutation.
	if err := call.Recheck(); err != nil {
		return err
	}
	refusalReason := ""
	permit := func(service, method, kind string) access {
		refusalReason = ""
		methodCtx := ctx
		if LongPollMethod(service, method) {
			methodCtx = call.WaitContext()
		}
		if binding.Scope == "" || methodCtx.Err() != nil {
			return accessDenied
		}
		granted := accessAllowed
		if policy != nil {
			if err := policy(policyContext(methodCtx, method, kind), peer, service, method); err != nil {
				if !errors.Is(err, ErrPolicyUnavailable) {
					var detail interface{ PermissionRefusalReason() string }
					if errors.As(err, &detail) {
						refusalReason = detail.PermissionRefusalReason()
					}
					return accessDenied
				}
				granted = accessUnavailable
			}
		}
		if methodCtx.Err() != nil || call.Recheck() != nil {
			return accessDenied
		}
		return granted
	}
	// Handlers run until the caller's timeout_ms or its close, and a caller
	// past either reads no reply.
	callCtx, done := api.CallContext(call.WaitContext(), call.Frame)
	defer done()
	reply, err := provider.dispatchFrameBindingContext(func() context.Context { return callCtx }, call.Frame, binding, permit, policy != nil, func() string { return refusalReason })
	if err != nil {
		return err
	}
	if err := callCtx.Err(); err != nil {
		return err
	}
	return call.Reply(reply)
}

// OperatorService is the wire name of the account-wide job operator profile.
const OperatorService = "abstraction.job/operator@1"

// dispatchFrame serves one generated exchange. decided reports a configured
// method policy: the operator profile crosses caller scopes and is forbidden
// without one (JOB-A13).
func (provider *Provider) dispatchFrame(frame []byte, scope string, permit permitFunc, decided bool) ([]byte, error) {
	return provider.dispatchFrameBinding(frame, Binding{Scope: scope}, permit, decided)
}

func (provider *Provider) dispatchFrameBinding(frame []byte, binding Binding, permit permitFunc, decided bool) ([]byte, error) {
	return provider.dispatchFrameBindingRefusal(frame, binding, permit, decided, nil)
}

func (provider *Provider) dispatchFrameBindingRefusal(frame []byte, binding Binding, permit permitFunc, decided bool, refusalReason func() string) ([]byte, error) {
	return provider.dispatchFrameBindingContext(context.Background, frame, binding, permit, decided, refusalReason)
}

func (provider *Provider) dispatchFrameBindingContext(ctx func() context.Context, frame []byte, binding Binding, permit permitFunc, decided bool, refusalReason func() string) ([]byte, error) {
	scope := binding.Scope
	operator := &bound{provider: provider, scope: boundScope(scope), binding: binding, ctx: ctx}
	allowed := provider.BindBinding(binding)
	if b, ok := allowed.(*bound); ok {
		// Admission runs under the Submit call's context [JOB-A16].
		b.ctx = ctx
	}
	inventory := provider.bindInventoryBinding(binding)
	if b, ok := inventory.(*bound); ok {
		// ObserveInventory waits under the call's context [JOB-N4].
		b.ctx = ctx
	}
	services := []api.ServedService{
		&api.RecoverableAcceptanceDispatcher{Handler: methodAcceptance{allowed: allowed, denied: provider.Bind(""), permit: permit, refusalReason: refusalReason}},
		&api.JobInventoryDispatcher{Handler: methodInventory{allowed: inventory, denied: provider.BindInventory(""), permit: permit}},
		&api.OperationControlDispatcher{Handler: methodOperations{allowed: provider.BindOperationsBinding(binding), denied: provider.BindOperations(""), permit: permit, ctx: ctx}},
		&api.JobOperatorDispatcher{Handler: methodOperator{bound: operator, permit: permit, decided: decided}},
	}
	// A kind's own operator service, such as the downloads', is served
	// beside the job's, under the same per-call decision (DL-O1).
	if kind := provider.kindService(operator, permit, decided); kind != nil {
		services = append(services, kind)
	}
	return api.ServeEndpoint(frame, "openabstractions", "", services...)
}

type methodAcceptance struct {
	allowed, denied api.RecoverableAcceptance
	permit          permitFunc
	refusalReason   func() string
}

func (h methodAcceptance) handler(method string) (api.RecoverableAcceptance, access) {
	return h.handlerFor(method, "")
}

// handlerFor decides method; Submit carries its submission's kind.
func (h methodAcceptance) handlerFor(method, kind string) (api.RecoverableAcceptance, access) {
	granted := h.permit("abstraction.job/acceptance@1", method, kind)
	if granted == accessAllowed {
		return h.allowed, granted
	}
	return h.denied, granted
}

const policyUnavailableReason = "policy decision unavailable; the same identity may be presented again"

func (h methodAcceptance) GetHistoryWindow() (api.HistoryWindow, error) {
	handler, _ := h.handler("GetHistoryWindow")
	return handler.GetHistoryWindow()
}
func (h methodAcceptance) Submit(s api.Submission) (api.AcceptanceResult, error) {
	handler, granted := h.handlerFor("Submit", s.Kind)
	if granted == accessUnavailable {
		return outcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason), nil
	}
	if granted == accessDenied && h.refusalReason != nil {
		if reason := h.refusalReason(); reason != "" {
			// A not_granted submit decision whose question was asked also
			// names the questions admission raises, in one refusal [JOB-A16].
			if b, ok := h.allowed.(*bound); ok {
				reason = b.nameAdmissionQuestions(reason, s)
			}
			return outcome(api.AcceptanceOutcomeForbidden, reason), nil
		}
	}
	return handler.Submit(s)
}

// SubmitWithExtensions is decided as Submit of its submission's kind: the
// extensions it carries grant nothing a Submit could not ask for [JOB-A20].
func (h methodAcceptance) SubmitWithExtensions(r api.SubmissionWithExtensions) (api.AcceptanceResult, error) {
	handler, granted := h.handlerFor("Submit", r.Submission.Kind)
	if granted == accessUnavailable {
		return outcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason), nil
	}
	if granted == accessDenied && h.refusalReason != nil {
		if reason := h.refusalReason(); reason != "" {
			if b, ok := h.allowed.(*bound); ok {
				reason = b.nameAdmissionQuestions(reason, r.Submission)
			}
			return outcome(api.AcceptanceOutcomeForbidden, reason), nil
		}
	}
	return handler.SubmitWithExtensions(r)
}
func (h methodAcceptance) Reconcile(id api.RequestIdentity) (api.AcceptanceResult, error) {
	handler, granted := h.handler("Reconcile")
	if granted == accessUnavailable {
		return outcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason), nil
	}
	return handler.Reconcile(id)
}
func (h methodAcceptance) CancelWork(id api.RequestIdentity) (api.CancellationResult, error) {
	handler, granted := h.handler("CancelWork")
	if granted == accessUnavailable {
		return api.CancellationResult{Outcome: api.CancellationOutcomeUnavailable}, nil
	}
	return handler.CancelWork(id)
}

type methodOperations struct {
	allowed, denied api.OperationControl
	permit          permitFunc
	ctx             func() context.Context
}

func (h methodOperations) FollowWork(id api.RequestIdentity, after string, waitMS int64) (api.WorkObservation, error) {
	return h.follow("FollowWork", id, after, waitMS, followWorkStamp)
}

func (h methodOperations) FollowJob(id api.RequestIdentity, after string, waitMS int64) (api.WorkObservation, error) {
	return h.follow("FollowJob", id, after, waitMS, followJobStamp)
}

func (h methodOperations) follow(method string, id api.RequestIdentity, after string, waitMS int64, stampOf followed) (api.WorkObservation, error) {
	permit := func() access { return h.permit("abstraction.job/operations@1", method, "") }
	mechanism := api.WorkObservationMechanismPolled
	switch permit() {
	case accessUnavailable:
		return api.WorkObservation{Outcome: api.WorkObservationOutcomeUnavailable, Mechanism: mechanism}, nil
	case accessDenied:
		return api.WorkObservation{Outcome: api.WorkObservationOutcomeForbidden, Mechanism: mechanism}, nil
	}
	ctx := context.Background()
	if h.ctx != nil {
		ctx = h.ctx()
	}
	return h.allowed.(*bound).followWork(ctx, id, after, waitMS, permit, stampOf)
}

func (h methodOperations) ObserveWork(id api.RequestIdentity) (api.ObservationResult, error) {
	switch h.permit("abstraction.job/operations@1", "ObserveWork", "") {
	case accessAllowed:
		return h.allowed.ObserveWork(id)
	case accessUnavailable:
		return api.ObservationResult{Outcome: api.ObservationOutcomeUnavailable}, nil
	}
	return h.denied.ObserveWork(id)
}
func (h methodOperations) ReadResult(id api.RequestIdentity, offset, max int64) (api.ResultRead, error) {
	switch h.permit("abstraction.job/operations@1", "ReadResult", "") {
	case accessAllowed:
		return h.allowed.ReadResult(id, offset, max)
	case accessUnavailable:
		return api.ResultRead{Outcome: api.ResultOutcomeUnavailable}, nil
	}
	return h.denied.ReadResult(id, offset, max)
}
func (h methodOperations) LinkResult(id api.RequestIdentity, destination string) (api.ResultLink, error) {
	switch h.permit("abstraction.job/operations@1", "LinkResult", "") {
	case accessAllowed:
		return h.allowed.LinkResult(id, destination)
	case accessUnavailable:
		return api.ResultLink{Outcome: api.LinkOutcomeUnavailable}, nil
	}
	return h.denied.LinkResult(id, destination)
}

type methodInventory struct {
	allowed, denied api.JobInventory
	permit          permitFunc
}

func (h methodInventory) ListWork(cursor string, limit int64) (api.InventoryPage, error) {
	switch h.permit("abstraction.job/inventory@1", "ListWork", "") {
	case accessAllowed:
		return h.allowed.ListWork(cursor, limit)
	case accessUnavailable:
		return inventoryRefusal(api.InventoryOutcomeUnavailable), nil
	}
	return h.denied.ListWork(cursor, limit)
}

// SubmitSet decides each member as Submit of its own kind: a set admits
// nothing a caller could not submit one member at a time [JOB-Y2, JOB-Y8].
func (h methodAcceptance) SubmitSet(set api.JobSet) (api.SetAcceptance, error) {
	decided := map[string]bool{}
	for _, m := range set.Members {
		kind := m.Submission.Kind
		if decided[kind] {
			continue
		}
		decided[kind] = true
		switch h.permit("abstraction.job/acceptance@1", "Submit", kind) {
		case accessUnavailable:
			return setOutcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason), nil
		case accessDenied:
			reason := "caller not authorized"
			if h.refusalReason != nil {
				if detail := h.refusalReason(); detail != "" {
					reason = detail
				}
			}
			return setOutcome(api.AcceptanceOutcomeForbidden, reason), nil
		}
	}
	if len(decided) == 0 {
		return h.denied.SubmitSet(set)
	}
	return h.allowed.SubmitSet(set)
}

func (h methodOperations) Children(parent api.RequestIdentity, cursor string) (api.InventoryPage, error) {
	switch h.permit("abstraction.job/operations@1", "Children", "") {
	case accessAllowed:
		return h.allowed.Children(parent, cursor)
	case accessUnavailable:
		return inventoryRefusal(api.InventoryOutcomeUnavailable), nil
	}
	return h.denied.Children(parent, cursor)
}

func (h methodOperations) Tree(id api.RequestIdentity) (api.WorkTree, error) {
	switch h.permit("abstraction.job/operations@1", "Tree", "") {
	case accessAllowed:
		return h.allowed.Tree(id)
	case accessUnavailable:
		return api.WorkTree{Outcome: api.ObservationOutcomeUnavailable, Nodes: []api.TreeNode{}}, nil
	}
	return h.denied.Tree(id)
}
