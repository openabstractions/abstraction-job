package acceptanceprovider

import (
	"errors"
	"unicode/utf8"

	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// boundScope is the caller scope a handler may use, or "" for none.
func boundScope(scope string) string {
	if len(scope) > MaxCallerScopeBytes || !utf8.ValidString(scope) {
		return ""
	}
	return scope
}

// methodOperator serves abstraction.job/operator@1: account-wide inventory and
// cross-scope cancellation, each decided per call by the configured method
// policy. With no configured policy every call is forbidden (JOB-A13).
type methodOperator struct {
	bound   *bound
	permit  permitFunc
	decided bool
}

func (h methodOperator) grant(method string) access {
	if !h.decided || h.bound.scope == "" || boxedBinding(h.bound.binding) {
		return accessDenied
	}
	return h.permit(OperatorService, method, "")
}

func (h methodOperator) ListAccountWork(cursor string, limit int64) (api.InventoryPage, error) {
	switch h.grant("ListAccountWork") {
	case accessAllowed:
		return h.bound.listWork(cursor, limit, true)
	case accessUnavailable:
		return inventoryRefusal(api.InventoryOutcomeUnavailable), nil
	}
	return inventoryRefusal(api.InventoryOutcomeForbidden), nil
}

// ListAccountUnits and ReadAccountUnit are decided by the same rule as
// ListAccountWork, abstraction.job/inventory.read, on every call and before
// any record is read [JOB-Y10].
func (h methodOperator) ListAccountUnits(cursor string, limit int64) (api.WorkUnitPage, error) {
	switch h.grant("ListAccountUnits") {
	case accessAllowed:
		return h.bound.listUnits(cursor, limit)
	case accessUnavailable:
		return unitRefusal(api.InventoryOutcomeUnavailable), nil
	}
	return unitRefusal(api.InventoryOutcomeForbidden), nil
}

func (h methodOperator) ReadAccountUnit(operationID string) (api.WorkTree, error) {
	if !validOperationID(operationID) {
		return api.WorkTree{Outcome: api.ObservationOutcomeInvalid, Nodes: []api.TreeNode{}}, nil
	}
	switch h.grant("ReadAccountUnit") {
	case accessAllowed:
		return h.bound.readAccountUnit(operationID), nil
	case accessUnavailable:
		return api.WorkTree{Outcome: api.ObservationOutcomeUnavailable, Nodes: []api.TreeNode{}}, nil
	}
	return api.WorkTree{Outcome: api.ObservationOutcomeForbidden, Nodes: []api.TreeNode{}}, nil
}

func (h methodOperator) CancelOperation(operationID string) (api.OperatorCancellation, error) {
	if !validOperationID(operationID) {
		return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeInvalid}, nil
	}
	switch h.grant("CancelOperation") {
	case accessAllowed:
		return h.bound.cancelOperation(operationID), nil
	case accessUnavailable:
		return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeUnavailable}, nil
	}
	return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeForbidden}, nil
}

// boxedBinding reports whether the caller runs inside an OA box (identity
// ID-O1), by its native peer or its bound subject. A box is never an actor
// (rights RIGHTS-B1): every operator@1 method refuses it as forbidden,
// whatever the method policy's rules name (box admission ruling §3
// condition 2).
func boxedBinding(b Binding) bool {
	if _, boxed := identity.BoxSubjectOf(b.Peer); boxed {
		return true
	}
	return b.Subject != nil && (identity.ValidOneBoxSubject(b.Subject.Executable) || identity.ValidOneBoxSubject(b.Subject.Program))
}

// cancelOperation records cancellation intent on any operation of this
// provider's store, naming the caller's scope as the intent's author.
func (b *bound) cancelOperation(operationID string) api.OperatorCancellation {
	_, err := b.provider.store.SetIntent(operationID, job.WantCancel, b.scope)
	staged := errors.Is(err, job.ErrTerminal) && b.provider.cancelStagedMember(operationID)
	if err == nil || errors.Is(err, job.ErrTerminal) {
		if cascadeErr := b.provider.cascadeCancel(operationID, b.scope); cascadeErr != nil {
			b.provider.reportError(cascadeErr)
			return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeUnavailable}
		}
	}
	switch {
	case err == nil || staged:
		return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeRequested}
	case errors.Is(err, job.ErrTerminal):
		return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeAlreadyTerminal}
	case errors.Is(err, job.ErrNotFound):
		return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeUnknown}
	}
	return api.OperatorCancellation{Outcome: api.OperatorCancellationOutcomeUnavailable}
}
