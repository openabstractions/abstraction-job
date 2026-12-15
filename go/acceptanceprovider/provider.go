// Package acceptanceprovider supplies service-owned recoverable admission to the
// existing FileStore, with an optional service-owned executor.
package acceptanceprovider

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	cas "github.com/openabstractions/abstraction-cas/go"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

const (
	// These guarantees concern admission to the job store, not execution effects.
	GuaranteeCallerExit           = "abstraction.job/caller-exit@1"
	GuaranteeServiceRestart       = "abstraction.job/service-restart@1"
	GuaranteeReconciliation       = "abstraction.job/reconciliation@1"
	MinimumRetentionMs      int64 = 24 * 60 * 60 * 1000
	MaxSpecBytes                  = 1024 * 1024
	MaxCallerScopeBytes           = 4096
)

func Guarantees() []string {
	return []string{GuaranteeCallerExit, GuaranteeServiceRestart, GuaranteeReconciliation}
}

type configuration struct {
	Version      int
	Owner, Epoch string
	RetentionMs  int64
	Execution    string `json:",omitempty"`
	// Features names journal encodings in use; see SupportedStorageFeatures.
	Features []string `json:",omitempty"`
}

// journal is private provider recovery metadata, never an application contract.
// prepared is durable acceptance before the single, stable-ID FileStore insert.
// published means insertion succeeded; a missing published record is corruption,
// not permission to create it again. sealed prevents delayed acceptance forever.
type journal struct {
	OwnershipProfile string `json:",omitempty"`
	Version          int
	Scope            string
	Subject          *AuthenticatedSubject `json:",omitempty"`
	SubjectOrigin    string                `json:",omitempty"`
	SubjectEvidence  string                `json:",omitempty"`
	Identity         api.RequestIdentity
	Phase            string
	Arguments        *api.Submission
	Receipt          *api.Receipt
	Reason           string
	WorkSpec         []byte   `json:",omitempty"`
	WorkRequires     []string `json:",omitempty"`
	OfferDownload    bool     `json:",omitempty"`
	// Origin is empty for admitted submissions. legacyMigrationOrigin marks work
	// an operator mapping converted; only such journals use LegacyPreparer.
	Origin string `json:",omitempty"`
	// ResultLost records JOB-A10: a published operation's result bytes are gone.
	ResultLost bool `json:",omitempty"`
	// ResultLinked records that LinkResult once gave the result another name
	// [JOB-A17]. Only such a result is collected, once it has no other name
	// left [DL-R37].
	ResultLinked bool `json:",omitempty"`
	// Label is the JOB-A12 display label stored once at acceptance, and
	// LabelDerived marks one the executor derived. Arguments never carry it.
	Label        string `json:",omitempty"`
	LabelDerived bool   `json:",omitempty"`
	// Extensions are the submission extensions the kind declared, stored
	// once at acceptance and copied into the operation record [JOB-A20].
	// Arguments never carry them.
	Extensions map[string]json.RawMessage `json:",omitempty"`
	// Parent, After, AfterOn and Group are the relations a set member's
	// operation record carries; Set names the set journal that admitted it
	// [JOB-Y1..Y5].
	Parent  string   `json:",omitempty"`
	After   []string `json:",omitempty"`
	AfterOn string   `json:",omitempty"`
	Group   string   `json:",omitempty"`
	Set     string   `json:",omitempty"`
}

const legacyMigrationOrigin = "abstraction.job/legacy-migration@1"

func (j *journal) workSpec() []byte {
	if j.Version == 2 {
		return j.WorkSpec
	}
	return j.Arguments.Spec
}

type Provider struct {
	resultMu    sync.RWMutex // ReadResult/LinkResult share; collection excludes both.
	observation workObservationState
	// inventoryJournals caches decoded journals for the inventory observes
	// (JOB-N4).
	inventoryJournals journalCache
	canonicalSubjects bool // configured before sharing; AcquireHost is the lifecycle owner
	inventory         inventoryState
	root              string
	config            configuration
	store             *job.FileStore
	executor          Executor
	subjectsMu        sync.RWMutex
	subjects          map[string]journalSubject
	// journalLost holds unfinished operations no readable journal names after
	// the start set one aside. They are neither offered nor claimed.
	journalLost map[string]bool
	// aside indexes the unreadable folder's journals by request path.
	aside setAsideIndex
	// features caches storage features already recorded in the owner header.
	features sync.Map
	// Tests inject failures at durable admission boundaries.
	fault func(string) error
	// report receives failures no reply carries; see SetErrorReporter.
	report func(error)
	// options are the start settings Open was given.
	options Options
	// linkAuthority decides LinkResult's caller authority; nil is
	// SameAuthority [JOB-A17].
	linkAuthority LinkAuthority
	// resultLinked hears each name LinkResult made; nil hears nothing.
	resultLinked func(ResultLinked)
	// ended is told when the executor ends an operation.
	ended atomic.Pointer[func()]
	// held is asked whether another owner holds a result; nil holds none.
	held atomic.Pointer[func(string) bool]
	// relationMu is held for reading by admission that names existing work,
	// and for writing while a collection pass retires work. relations
	// counts the operations indexed with a parent or dependencies.
	relationMu sync.RWMutex
	relations  atomic.Uint64
	// standing decides accepted work again while it runs [JOB-A18].
	standing standingState
	// treeActive is set while unfinished work may name a relation
	// [JOB-Y1..Y9]. treeWake tells the tree clock a new relation arrived.
	treeActive   atomic.Bool
	treeWake     chan struct{}
	treeWakeOnce sync.Once
	// children indexes accepted operations by their parent, and pendingSets
	// maps a prepared set's unwritten member journals to the set; both are
	// guarded by subjectsMu [JOB-Y2, JOB-Y6].
	children    map[string][]string
	pendingSets map[string]string
	// groups indexes accepted operations by their group, guarded by
	// subjectsMu [JOB-Y10].
	groups map[string][]string
}

type journalSubject struct {
	scope       string
	subject     *AuthenticatedSubject
	origin      string
	workOrigin  string
	evidence    string
	journalPath string
	offer       bool
	// kind is the accepted submission's kind, which a standing decision
	// names [JOB-A18].
	kind string
	// parent is the operation this one is a child of [JOB-Y6], and group the
	// group it is a member of [JOB-Y10].
	parent string
	group  string
}

// ErrOperationScope reports an operation accepted in another caller scope.
var ErrOperationScope = errors.New("acceptance: operation scope mismatch")

// OperationOwnedBy reports whether this provider accepted the operation in the
// given caller scope. Another scope's operation and an unknown one report
// false with no error; an unreadable index entry is an error.
func (p *Provider) OperationOwnedBy(operationID, scope string) (bool, error) {
	if !validOperationID(operationID) {
		return false, nil
	}
	_, found, err := p.SubjectForOperation(operationID, scope)
	if errors.Is(err, ErrOperationScope) || !found {
		return false, nil
	}
	return err == nil, err
}

// OperationEnded reports whether an accepted operation has reached a terminal
// state. found is false for an operation this provider does not hold.
func (p *Provider) OperationEnded(operationID string) (ended, found bool, err error) {
	if !validOperationID(operationID) {
		return false, false, nil
	}
	record, err := p.loadOperationRecord(operationID)
	if errors.Is(err, job.ErrNotFound) {
		return false, false, nil
	}
	if err != nil {
		return false, true, err
	}
	return record.State.Terminal(), true, nil
}

// SubjectForOperation returns the subject retained with this exact operation.
// A nil subject with found=true is an older journal. Missing or conflicting
// evidence never becomes a subject by looking up another operation's scope.
func (p *Provider) SubjectForOperation(operationID, scope string) (*AuthenticatedSubject, bool, error) {
	p.subjectsMu.RLock()
	record, found := p.subjects[operationID]
	p.subjectsMu.RUnlock()
	if !found {
		return nil, false, nil
	}
	if record.scope != scope {
		return nil, true, ErrOperationScope
	}
	if record.subject == nil {
		return nil, true, nil
	}
	j, err := p.indexedJournal(operationID, record)
	if err != nil {
		return nil, true, err
	}
	subject := *j.Subject
	return &subject, true, nil
}

// executionSubjectForOperation lets the trusted executor ask for the owner of
// its actual operation without rewriting prepared work to add a scope. Public
// SubjectForOperation and nonempty scoped requests retain strict scope matching.
func (p *Provider) executionSubjectForOperation(operationID, scope string) (*AuthenticatedSubject, bool, error) {
	if scope == "" {
		p.subjectsMu.RLock()
		record, found := p.subjects[operationID]
		p.subjectsMu.RUnlock()
		if !found {
			return nil, false, nil
		}
		scope = record.scope
	}
	return p.SubjectForOperation(operationID, scope)
}

func (p *Provider) migratedOperation(operationID string) (bool, error) {
	p.subjectsMu.RLock()
	record, found := p.subjects[operationID]
	p.subjectsMu.RUnlock()
	if !found {
		return false, errors.New("acceptance: operation migration evidence unavailable")
	}
	if _, err := p.indexedJournal(operationID, record); err != nil {
		return false, err
	}
	return record.workOrigin == legacyMigrationOrigin, nil
}

func (p *Provider) indexedJournal(operationID string, record journalSubject) (*journal, error) {
	// Re-read durable evidence instead of granting on a cached subject alone.
	if err := regularFile(record.journalPath); err != nil {
		return nil, err
	}
	data, err := cas.Read(record.journalPath)
	if err != nil {
		return nil, err
	}
	j, err := p.decodeJournal(data)
	if err != nil || j.Receipt == nil || j.Receipt.OperationID != operationID || j.Scope != record.scope || j.SubjectOrigin != record.origin || j.SubjectEvidence != record.evidence || (j.Subject == nil) != (record.subject == nil) || (j.Subject != nil && *j.Subject != *record.subject) || p.requestPath(j.Scope, j.Identity) != record.journalPath {
		return nil, errors.New("acceptance: operation subject evidence unavailable")
	}
	if j.Origin != record.workOrigin {
		return nil, errors.New("acceptance: operation migration evidence changed")
	}
	return j, nil
}

func (p *Provider) indexJournal(path string, j *journal) error {
	if j.Receipt == nil {
		return nil
	}
	id := j.Receipt.OperationID
	p.subjectsMu.Lock()
	defer p.subjectsMu.Unlock()
	if p.subjects == nil {
		p.subjects = make(map[string]journalSubject)
	}
	if prior, ok := p.subjects[id]; ok {
		if prior.journalPath != path {
			return errors.New("acceptance: duplicate operation association")
		}
		if prior.workOrigin != j.Origin {
			return errors.New("acceptance: operation migration evidence changed")
		}
	}
	var subject *AuthenticatedSubject
	if j.Subject != nil {
		copy := *j.Subject
		subject = &copy
	}
	kind := ""
	if j.Arguments != nil {
		kind = j.Arguments.Kind
	}
	if _, known := p.subjects[id]; !known && j.Parent != "" {
		if p.children == nil {
			p.children = map[string][]string{}
		}
		p.children[j.Parent] = append(p.children[j.Parent], id)
	}
	if _, known := p.subjects[id]; !known && (j.Parent != "" || len(j.After) > 0) {
		p.relations.Add(1)
	}
	if _, known := p.subjects[id]; !known && j.Group != "" {
		if p.groups == nil {
			p.groups = map[string][]string{}
		}
		p.groups[j.Group] = append(p.groups[j.Group], id)
	}
	// A readable journal names the operation again, so its work is no
	// longer held.
	delete(p.journalLost, id)
	p.subjects[id] = journalSubject{scope: j.Scope, subject: subject, origin: j.SubjectOrigin, workOrigin: j.Origin, evidence: j.SubjectEvidence, journalPath: path, offer: j.OfferDownload, kind: kind, parent: j.Parent, group: j.Group}
	if subject != nil {
		p.standing.wakeClock()
	}
	if j.Parent != "" || len(j.After) > 0 || j.Group != "" {
		p.treeActive.Store(true)
		p.wakeTree()
	}
	return nil
}

// errResultLostNotRecorded marks a lost result whose journal record failed.
var errResultLostNotRecorded = errors.New("acceptance: lost result not recorded")

// SetErrorReporter receives failures the provider cannot return to a caller,
// such as a lost result whose journal record failed. Set it before serving;
// nil drops them.
func (p *Provider) SetErrorReporter(report func(error)) { p.report = report }

// evidenceUnavailable reports why the owner's recovery evidence could not be
// read at site and answers the detail text the caller sees.
func (p *Provider) evidenceUnavailable(site string, err error) string {
	p.reportError(fmt.Errorf("acceptance: owner recovery evidence unavailable at %s: %w", site, err))
	return "owner recovery evidence unavailable"
}

func (p *Provider) reportError(err error) {
	if err != nil && p.report != nil {
		p.report(err)
	}
}

// Executor is a service-owned worker. Prepare is a deterministic, side-effect-free
// transformation, stable across versions sharing a Profile. Recovery verifies it.
// Serve uses the provider's store and the host lifetime, never a request context.
type Executor interface {
	Profile() string
	Prepare(operationID, kind string, spec []byte) ([]byte, error)
	Serve(context.Context, job.Store) error
}

// SubjectLookup reads private journal evidence for the actual claimed record.
// An empty scope selects its receiving-side indexed scope for execution owner
// attribution; a nonempty scope must match exactly. This callback is never wire input.
type SubjectLookup func(operationID, scope string) (*AuthenticatedSubject, bool, error)

// SubjectServingExecutor receives recovery evidence without changing the job
// wire contract or the old executor Serve method.
type SubjectServingExecutor interface {
	ServeWithSubjectLookup(context.Context, job.Store, SubjectLookup) error
}

// MigrationLookup reports whether MigrateLegacy created the operation,
// read from its checked journal. An error means the fact is unavailable.
type MigrationLookup func(operationID string) (bool, error)

// MigrationServingExecutor receives the subject and migration lookups.
type MigrationServingExecutor interface {
	ServeWithMigrationLookup(context.Context, job.Store, SubjectLookup, MigrationLookup) error
}

// GuaranteedExecutor prepares execution requirements under the same deterministic,
// side-effect-free contract as Prepare. A profile preserves the meaning of every
// advertised promise across restarts. Dependencies may remain unavailable while
// retained work waits; preparation must not reinterpret it using current offers.
type GuaranteedExecutor interface {
	Executor
	ExecutionGuarantees() []string
	// required contains execution promises after admission promises are removed.
	// Return the immutable work specification and its placement requirements.
	PrepareWithGuarantees(operationID, kind string, spec []byte, required []string) ([]byte, []string, error)
}

// LabelDeriver derives a display label for a submission whose caller supplied
// none [JOB-A12]. It reads only what is safe to show a person, never a
// credential, query or private path. An empty result, or one outside the label
// limits, leaves the label absent. It runs before acceptance and has no effects.
type LabelDeriver interface {
	DeriveLabel(kind string, spec []byte) string
}

// ExtensionDeclarer is an optional part of an Executor: the record extensions
// a submission of kind may set [JOB-A20]. The provider copies a declared key
// into the operation record at acceptance and drops every other with one
// log line. The kind reads the value; one it cannot read takes its default.
type ExtensionDeclarer interface {
	SubmitExtensions(kind string) []string
}

// LegacyPreparer reproduces work recorded before service ownership. It is used
// only for journals written by MigrateLegacy; Submit never reaches it, so a new
// caller cannot obtain legacy preparation. The same determinism rules as Prepare
// apply, and the profile must change whenever its meaning changes.
type LegacyPreparer interface {
	PrepareLegacy(operationID, kind string, spec []byte, required []string) ([]byte, []string, error)
}

// RecoverableExecutor names the execution guarantees its profile keeps meaning
// for accepted work across restarts, including a guarantee whose dependency
// cannot answer now, such as a network cost source that has not started. The
// provider offers new submissions only ExecutionGuarantees, and recovers
// journals requiring any guarantee named here. Accepted work whose dependency
// is absent stays accepted and waits for it, and the executor reports that
// wait [JOB-A15]. Preparation must not depend on the dependency either.
type RecoverableExecutor interface {
	RecoveryGuarantees() []string
}

// AdmissionChecker refuses a submission its executor can never serve for the
// submitting caller, before the provider journals, accepts or seals anything
// [JOB-A16]. The provider asks it only for an identity with no journal whose
// guarantees it supports. It returns "" to admit, "forbidden" with the
// executor's reason when a rights decision refused this caller, "invalid"
// with the reason for any other refusal the caller can repair (the same
// identity is admissible afterwards in both cases), or "unavailable" when the
// executor could not obtain its decision [JOB-A9]. It has no effects. ctx is
// the Submit call's context, which ends at the caller's deadline
// (abstraction-ipc IPC-A1) or when the caller closes.
type AdmissionChecker interface {
	CheckAdmission(ctx context.Context, scope, kind string, spec []byte, required []string) (api.AcceptanceOutcome, string)
}

// SubjectAdmissionChecker evaluates a new key using receiver-bound identity,
// within the Submit call's context. The executor still checks current rights
// at the point of use.
type SubjectAdmissionChecker interface {
	CheckSubjectAdmission(ctx context.Context, binding Binding, kind string, spec []byte, required []string) (api.AcceptanceOutcome, string)
}

// SupportedGuarantees is the vocabulary this configured provider can negotiate.
func (p *Provider) SupportedGuarantees() []string {
	values := Guarantees()
	if e, ok := p.executor.(GuaranteedExecutor); ok {
		values = appendGuarantees(values, e.ExecutionGuarantees())
	}
	return values
}

// recoverableGuarantees is the vocabulary accepted work may require when the
// provider reopens it: what it offers now and what its profile recovers.
func (p *Provider) recoverableGuarantees() []string {
	values := p.SupportedGuarantees()
	if e, ok := p.executor.(RecoverableExecutor); ok {
		values = appendGuarantees(values, e.RecoveryGuarantees())
	}
	return values
}

func appendGuarantees(values, more []string) []string {
	for _, g := range more {
		if g != "" && len(g) <= 256 && utf8.ValidString(g) && !slices.Contains(values, g) {
			values = append(values, g)
		}
	}
	return values
}

func (p *Provider) acceptedGuarantees(required []string) ([]string, error) {
	return acceptedFrom(p.SupportedGuarantees(), required)
}

func acceptedFrom(supported, required []string) ([]string, error) {
	values := Guarantees()
	for _, g := range required {
		if !slices.Contains(supported, g) {
			return nil, fmt.Errorf("unsupported guarantee: %s", g)
		}
		if !slices.Contains(values, g) {
			values = append(values, g)
		}
	}
	return values, nil
}

// ScopedPreparer prepares work with the authenticated caller scope that
// submitted it, for an executor that acts for that caller after admission, for
// example by applying a credential the submission names. scope is the
// provider's opaque caller namespace and grants nothing by itself. It replaces
// Prepare and PrepareWithGuarantees for new submissions under the same
// determinism rules; recovery passes the journaled scope, so the same scope and
// arguments must produce the same work and requirements.
type ScopedPreparer interface {
	PrepareScoped(scope, operationID, kind string, spec []byte, required []string) ([]byte, []string, error)
}

// SubjectScopedPreparer receives the receiver-bound subject for newly accepted
// work. Legacy journals continue through ScopedPreparer byte-for-byte.
type SubjectScopedPreparer interface {
	PrepareSubjectScoped(binding Binding, operationID, kind string, spec []byte, required []string) ([]byte, []string, error)
}

func (p *Provider) prepareBinding(binding Binding, id string, s api.Submission) ([]byte, []string, error) {
	if binding.Subject == nil {
		return p.prepare(binding.Scope, id, s)
	}
	e, ok := p.executor.(SubjectScopedPreparer)
	if !ok {
		return p.prepare(binding.Scope, id, s)
	}
	extra := []string{}
	for _, g := range s.RequiredGuarantees {
		if !slices.Contains(Guarantees(), g) {
			extra = append(extra, g)
		}
	}
	work, requires, err := e.PrepareSubjectScoped(binding, id, s.Kind, bytes.Clone(s.Spec), slices.Clone(extra))
	if len(requires) > 64 {
		return nil, nil, errors.New("too many execution requirements")
	}
	for _, g := range requires {
		if g == "" || len(g) > 256 || !utf8.ValidString(g) {
			return nil, nil, errors.New("invalid execution requirement")
		}
	}
	if len(requires) == 0 {
		requires = nil
	}
	return bytes.Clone(work), slices.Clone(requires), err
}

func (p *Provider) prepareJournal(j *journal) ([]byte, []string, error) {
	if j.Subject != nil {
		if j.Origin != "" {
			return nil, nil, errors.New("acceptance: subject on migrated work")
		}
		return p.prepareBinding(Binding{Scope: j.Scope, Subject: j.Subject, Origin: j.SubjectOrigin, Evidence: j.SubjectEvidence}, j.Receipt.OperationID, *j.Arguments)
	}
	return p.prepareOrigin(j.Scope, j.Receipt.OperationID, *j.Arguments, j.Origin)
}

func (p *Provider) prepare(scope, id string, s api.Submission) ([]byte, []string, error) {
	extra := []string{}
	for _, g := range s.RequiredGuarantees {
		if !slices.Contains(Guarantees(), g) {
			extra = append(extra, g)
		}
	}
	if e, ok := p.executor.(ScopedPreparer); ok {
		work, requires, err := e.PrepareScoped(scope, id, s.Kind, bytes.Clone(s.Spec), slices.Clone(extra))
		if len(requires) > 64 {
			return nil, nil, errors.New("too many execution requirements")
		}
		for _, g := range requires {
			if g == "" || len(g) > 256 || !utf8.ValidString(g) {
				return nil, nil, errors.New("invalid execution requirement")
			}
		}
		if len(requires) == 0 {
			requires = nil
		}
		return bytes.Clone(work), slices.Clone(requires), err
	}
	if len(extra) != 0 {
		e, ok := p.executor.(GuaranteedExecutor)
		if !ok {
			return nil, nil, errors.New("execution guarantees unavailable")
		}
		work, requires, err := e.PrepareWithGuarantees(id, s.Kind, bytes.Clone(s.Spec), slices.Clone(extra))
		if len(requires) > 64 {
			return nil, nil, errors.New("too many execution requirements")
		}
		for _, g := range requires {
			if g == "" || len(g) > 256 || !utf8.ValidString(g) {
				return nil, nil, errors.New("invalid execution requirement")
			}
		}
		return bytes.Clone(work), slices.Clone(requires), err
	}
	if p.executor == nil {
		return nil, nil, nil
	}
	work, err := p.executor.Prepare(id, s.Kind, bytes.Clone(s.Spec))
	return bytes.Clone(work), nil, err
}

func (p *Provider) prepareOrigin(scope, id string, s api.Submission, origin string) ([]byte, []string, error) {
	if origin == "" {
		return p.prepare(scope, id, s)
	}
	if origin != legacyMigrationOrigin {
		return nil, nil, errors.New("unknown work origin")
	}
	if p.executor == nil {
		return nil, nil, nil
	}
	e, ok := p.executor.(LegacyPreparer)
	if !ok {
		return nil, nil, errors.New("executor cannot accept migrated legacy work")
	}
	extra := []string{}
	for _, g := range s.RequiredGuarantees {
		if !slices.Contains(Guarantees(), g) {
			extra = append(extra, g)
		}
	}
	work, requires, err := e.PrepareLegacy(id, s.Kind, bytes.Clone(s.Spec), extra)
	if len(requires) > 64 {
		return nil, nil, errors.New("too many execution requirements")
	}
	for _, g := range requires {
		if g == "" || len(g) > 256 || !utf8.ValidString(g) {
			return nil, nil, errors.New("invalid execution requirement")
		}
	}
	return bytes.Clone(work), slices.Clone(requires), err
}

func OpenWithExecutor(root, logicalOwner string, executor Executor, options ...Options) (*Provider, error) {
	return open(root, logicalOwner, executor, false, startOptions(options))
}

// OpenManaged opens private service-owned storage and retains its logical owner
// across restarts. A fresh root allocates its owner under the existing owner.json
// CAS lock. Existing acceptance configuration must have a compatible profile;
// unowned legacy jobs are never adopted. This is a service configuration API.
func OpenManaged(root string, executor Executor, options ...Options) (*Provider, error) {
	return open(root, "", executor, true, startOptions(options))
}

// LogicalOwner is the persistent receipt and discovery identity of this provider.
func (p *Provider) LogicalOwner() string { return p.config.Owner }

func (p *Provider) Execute(ctx context.Context) error {
	if p.executor == nil {
		return errors.New("acceptance: execution not configured")
	}
	// With a standing decision the executor's store decides each claim,
	// renewal and progress write again, and a clock decides the rest
	// [JOB-A18].
	store := p.executorStore(ctx)
	if p.standing.decide != nil {
		// The clock's pass returns before Execute does, so nothing it
		// started writes to the store afterwards.
		clock, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.standingClock(clock)
		}()
		defer func() {
			stop()
			<-done
		}()
	}
	// Groups, dependency failures and cascaded cancels run beside the
	// executor and stop before Execute returns [JOB-Y3, JOB-Y5, JOB-Y9].
	tree, stopTree := context.WithCancel(ctx)
	treeDone := make(chan struct{})
	go func() {
		defer close(treeDone)
		p.treeClock(tree)
	}()
	defer func() {
		stopTree()
		<-treeDone
	}()
	if executor, ok := p.executor.(MigrationServingExecutor); ok {
		return executor.ServeWithMigrationLookup(ctx, store, p.executionSubjectForOperation, p.migratedOperation)
	}
	if executor, ok := p.executor.(SubjectServingExecutor); ok {
		return executor.ServeWithSubjectLookup(ctx, store, p.executionSubjectForOperation)
	}
	return p.executor.Serve(ctx, store)
}

// Open is a service configuration API. root is private, local, service-owned
// storage on a filesystem supported by CAS. Never expose it through a client API.
// Recovery completes prepared insertions before the provider becomes available.
// A collection pass retires the journal and record of finished work once its
// result retention has passed and none of its files remains.
// A journal the start cannot use is set aside and the provider starts with the
// rest; options may name a hook that hears each one.
func Open(root, logicalOwner string, options ...Options) (*Provider, error) {
	return open(root, logicalOwner, nil, false, startOptions(options))
}

func open(root, logicalOwner string, executor Executor, managed bool, options Options) (*Provider, error) {
	if root == "" || (!managed && logicalOwner == "") || len(logicalOwner) > 1024 || !utf8.ValidString(logicalOwner) {
		return nil, fmt.Errorf("acceptance: root and logical owner required")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	version, profile, err := storageProfile(executor)
	if err != nil {
		return nil, err
	}
	// Refuse incompatible existing metadata before creating directories or CAS
	// lock files. The locked callback repeats validation against races.
	if _, err = checkConfiguration(root, logicalOwner, version, profile, managed); err != nil {
		return nil, err
	}
	p := &Provider{root: root, executor: executor, options: options}
	if err = os.MkdirAll(p.requests(), 0700); err != nil {
		return nil, err
	}
	if err = regularFile(filepath.Join(root, "acceptance", "owner.json")); err != nil {
		return nil, err
	}
	err = cas.Change(filepath.Join(root, "acceptance", "owner.json"), func(cur []byte) ([]byte, error) {
		if cur == nil {
			// Execution roots belong exclusively to this admission provider.
			// Legacy records carry no evidence authorizing their adoption here.
			if executor != nil || managed {
				if err := freshRoot(root); err != nil {
					return nil, err
				}
			}
			if managed {
				logicalOwner = "openabstractions.job/" + job.NewID()
			}
			p.config = configuration{Version: version, Owner: logicalOwner, Epoch: job.NewID(), RetentionMs: MinimumRetentionMs, Execution: profile}
			return json.Marshal(p.config)
		}
		var err error
		p.config, err = validateConfiguration(cur, logicalOwner, version, profile, managed)
		if err != nil {
			return nil, err
		}
		return cur, nil
	})
	if err != nil {
		return nil, err
	}
	p.store, err = job.NewFileStore(root)
	if err != nil {
		return nil, err
	}
	preparedSets, err := p.recoverSets()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(p.requests())
	if err != nil {
		return nil, err
	}
	skipped := false
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		// One journal the start cannot use costs only its own operation;
		// the provider starts with the rest.
		j, err := p.startJournal(filepath.Join(p.requests(), entry.Name()))
		if err != nil {
			return nil, err
		}
		if j == nil {
			skipped = true
		}
	}
	if p.repairSetAside() {
		skipped = true
	}
	// A journal moved aside on an earlier start leaves its work unjournaled
	// on every later start, so the hold is decided again each time.
	if skipped || p.quarantinedJournals() {
		p.holdUnjournaledWork()
	}
	for _, path := range preparedSets {
		if err := p.publishSet(path); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// Bind takes the authenticated, authorized caller scope from the receiving
// boundary. It must not receive an unverified request field or upstream claim.
// An empty scope always yields forbidden (including on history-window lookup).
func (p *Provider) Bind(authenticatedCallerScope string) api.RecoverableAcceptance {
	return p.BindBinding(Binding{Scope: authenticatedCallerScope})
}

// BindBinding accepts only identity selected by the receiving boundary.
func (p *Provider) BindBinding(binding Binding) api.RecoverableAcceptance {
	if binding.valid() != nil {
		binding = Binding{}
	}
	return &bound{provider: p, scope: binding.Scope, binding: binding}
}

type bound struct {
	provider *Provider
	scope    string
	binding  Binding
	// ctx is the serving call's context; nil outside one.
	ctx func() context.Context
	// memberExtensions are runtime-written extensions per set member, kept
	// past the kind's submit declaration; nil for every caller's set.
	memberExtensions []map[string]json.RawMessage
}

// callContext is the serving call's context, which ends at the caller's
// deadline or close, or the background outside a call.
func (b *bound) callContext() context.Context {
	if b.ctx == nil {
		return context.Background()
	}
	return b.ctx()
}

func (p *Provider) requests() string { return filepath.Join(p.root, "acceptance", "requests") }
func (p *Provider) requestPath(scope string, id api.RequestIdentity) string {
	parts := []string{scope, "abstraction.job/acceptance@1", id.HistoryEpoch, id.Key}
	if id.Attempt != 0 {
		// Attempt zero keeps the path of journals written before attempts existed.
		parts = append(parts, fmt.Sprint(id.Attempt))
	}
	b, err := json.Marshal(parts)
	if err != nil {
		// A []string always encodes, and the journal path has no failure to return.
		panic("acceptance: encode request path: " + err.Error())
	}
	h := sha256.Sum256(b)
	return filepath.Join(p.requests(), hex.EncodeToString(h[:])+".json")
}

// errIneligibleAttempt aborts a journal transaction for an attempt that
// JOB-A7 does not yet allow, so nothing is accepted or sealed for it.
var errIneligibleAttempt = errors.New("acceptance: attempt not eligible")

// readJournal loads one caller-scoped journal outside its lock. Journals are
// replaced atomically, so a reader sees one complete version. Absence is nil.
func (p *Provider) readJournal(scope string, id api.RequestIdentity) (*journal, string, error) {
	path := p.requestPath(scope, id)
	if err := regularFile(path); err != nil {
		return nil, path, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, path, nil
	}
	if err != nil {
		return nil, path, err
	}
	j, err := p.decodeJournal(data)
	if err != nil {
		return nil, path, err
	}
	if j.Scope != scope || j.Identity != id {
		return nil, path, fmt.Errorf("acceptance: journal identity mismatch")
	}
	return j, path, nil
}

// attemptEvidence gathers JOB-A7 evidence for id from earlier attempts. Every
// state it relies on (failed, sealed) is irreversible, so evidence read before
// the journal lock stays true when the lock is taken.
func (b *bound) attemptEvidence(id api.RequestIdentity) AttemptEvidence {
	p := b.provider
	previous := id
	previous.Attempt--
	previousOwner, err := b.ownershipSnapshot(previous)
	if err != nil {
		return AttemptEvidence{Previous: "contradictory"}
	}
	j, path, err := p.readJournal(previousOwner.scope, previous)
	switch {
	case err != nil:
		return AttemptEvidence{Previous: "contradictory"}
	case j == nil:
		return AttemptEvidence{Previous: "absent"}
	}
	e := AttemptEvidence{Previous: "sealed"}
	if j.Phase != "sealed" {
		e.Previous = "accepted"
		if p.materialize(path) == nil {
			if record, err := p.loadOperationRecord(j.Receipt.OperationID); err == nil {
				e.State = string(record.State)
			}
		}
		if j.ResultLost {
			// A recorded loss is typed terminal failure and permits the next attempt.
			e.State = string(job.StateFailed)
		}
	}
	for walk := j; walk != nil; {
		if walk.Phase != "sealed" {
			e.LatestAccepted = walk.Arguments
			break
		}
		if walk.Identity.Attempt == 0 {
			break
		}
		earlier := walk.Identity
		earlier.Attempt--
		earlierOwner, lookupErr := b.ownershipSnapshot(earlier)
		if lookupErr != nil {
			return AttemptEvidence{Previous: "contradictory"}
		}
		if walk, _, err = p.readJournal(earlierOwner.scope, earlier); err != nil {
			return AttemptEvidence{Previous: "contradictory"}
		}
	}
	return e
}

func strict(b []byte, v any) error {
	if len(b) == 0 || len(b) > 4*MaxSpecBytes+16384 {
		return fmt.Errorf("acceptance: invalid recovery record size")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return fmt.Errorf("acceptance: trailing recovery data")
	}
	return nil
}

func regularFile(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("acceptance: recovery path is not a regular file")
	}
	return nil
}
func (p *Provider) decodeJournal(b []byte) (*journal, error) {
	var j journal
	if err := strict(b, &j); err != nil {
		return nil, err
	}
	if j.Version != p.config.Version || j.Scope == "" || len(j.Scope) > MaxCallerScopeBytes || j.Identity.Attempt < 0 || j.Identity.Key == "" || len(j.Identity.Key) > 1024 || j.Identity.HistoryEpoch != p.config.Epoch || len(j.Reason) > 1024 {
		return nil, fmt.Errorf("acceptance: invalid recovery identity")
	}
	if j.Origin != "" && j.Origin != legacyMigrationOrigin {
		return nil, fmt.Errorf("acceptance: unsupported work origin")
	}
	if j.Subject != nil || j.SubjectOrigin != "" || j.SubjectEvidence != "" {
		_, marked := p.features.Load(StorageFeatureSubjects)
		if !marked && !slices.Contains(p.config.Features, StorageFeatureSubjects) {
			return nil, fmt.Errorf("acceptance: subject storage feature missing")
		}
		if err := journalBinding(&j).valid(); err != nil || j.Subject == nil {
			return nil, fmt.Errorf("acceptance: invalid recovery subject")
		}
	}
	if j.OwnershipProfile != "" {
		scope, err := canonicalSubjectScope(journalBinding(&j))
		_, marked := p.features.Load(StorageFeatureCanonicalSubjects)
		if j.OwnershipProfile != nativeOwnershipProfile || err != nil || scope != j.Scope || (!marked && !slices.Contains(p.config.Features, StorageFeatureCanonicalSubjects)) {
			return nil, errors.New("acceptance: invalid native ownership profile")
		}
	}
	if label, err := NormalizeLabel(j.Label); err != nil || label != j.Label || (j.LabelDerived && j.Label == "") {
		return nil, fmt.Errorf("acceptance: invalid recovery label")
	}
	if err := validStoredExtensions(j.Extensions); err != nil {
		return nil, err
	}
	if err := p.validateRelations(&j); err != nil {
		return nil, err
	}
	if j.OfferDownload {
		if _, marked := p.features.Load(storageFeatureOfferMembers); !marked && !slices.Contains(p.config.Features, storageFeatureOfferMembers) {
			return nil, errors.New("acceptance: offer download member storage feature missing")
		}
		if j.Set == "" || j.OwnershipProfile != nativeOwnershipProfile || j.SubjectOrigin != "local" ||
			j.Origin != "" || j.Arguments == nil || j.Arguments.Kind != offerDownloadKind {
			return nil, errors.New("acceptance: inconsistent offer download member")
		}
	}
	if j.Phase == "sealed" {
		if j.Parent != "" || len(j.After) != 0 || j.AfterOn != "" || j.Group != "" || j.Set != "" {
			return nil, fmt.Errorf("acceptance: contradictory seal")
		}
		if j.Arguments != nil || j.Receipt != nil || len(j.WorkSpec) != 0 || len(j.WorkRequires) != 0 || j.Origin != "" || j.ResultLost || j.ResultLinked || j.Label != "" || len(j.Extensions) != 0 {
			return nil, fmt.Errorf("acceptance: contradictory seal")
		}
		return &j, nil
	}
	if (j.Phase != "prepared" && j.Phase != "published") || j.Arguments == nil || j.Receipt == nil {
		return nil, fmt.Errorf("acceptance: invalid recovery phase")
	}
	if len(j.Receipt.OperationID) > 128 {
		return nil, fmt.Errorf("acceptance: invalid operation identifier")
	}
	for _, c := range j.Receipt.OperationID {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c == '-') {
			return nil, fmt.Errorf("acceptance: invalid operation identifier")
		}
	}
	v := ReconcileEvidence(j.Scope, p.config.Owner, j.Identity, nil, Evidence{CallerScope: j.Scope, Identity: j.Identity, Arguments: j.Arguments, Receipt: j.Receipt, HistoryAvailable: true})
	if v.Outcome != api.AcceptanceOutcomeAccepted || j.Receipt.HistoryRetentionMs != p.config.RetentionMs {
		return nil, fmt.Errorf("acceptance: contradictory recovery receipt")
	}
	// Recovery reads what the profile keeps, so one guarantee whose dependency
	// cannot answer yet leaves its work waiting and never closes the store.
	expectedGuarantees, err := acceptedFrom(p.recoverableGuarantees(), j.Arguments.RequiredGuarantees)
	if err != nil || len(j.Receipt.AcceptedGuarantees) != len(expectedGuarantees) {
		return nil, fmt.Errorf("%w: unsupported recovery guarantee", errJournalProfile)
	}
	for _, g := range j.Receipt.AcceptedGuarantees {
		if !slices.Contains(expectedGuarantees, g) {
			return nil, fmt.Errorf("%w: unsupported recovery guarantee", errJournalProfile)
		}
	}
	if err := validateSpec(*j.Arguments); err != nil {
		return nil, err
	}
	if p.executor == nil {
		if len(j.WorkSpec) != 0 || len(j.WorkRequires) != 0 {
			return nil, fmt.Errorf("%w: unexpected execution specification", errJournalProfile)
		}
		return &j, nil
	}
	var recordErr error
	if j.Origin == "" {
		// Finished work never runs again, so a later release's preparation
		// has nothing to agree with. Migrated work still needs an executor
		// that prepares its origin, and compares under the additive rule.
		finished, err := p.operationFinished(&j)
		if finished {
			return &j, nil
		}
		recordErr = err
	}
	expected, requires, err := p.prepareJournal(&j)
	if err != nil || !slices.Equal(requires, j.WorkRequires) || !additiveSpec(j.WorkSpec, expected) {
		if recordErr != nil {
			// The work may be finished; the record that says so could not
			// be read. This is no verdict on the journal.
			// The record's own error stays text, so a fault in the record
			// is never read as a fault in this journal.
			return nil, fmt.Errorf("%w: %v", errOperationUnreadable, recordErr)
		}
		return nil, fmt.Errorf("%w: incompatible execution specification", errJournalProfile)
	}
	return &j, nil
}

// errOperationUnreadable reports a journal decodeJournal could not judge
// because its operation record could not be read. The journal stays where it
// is, and a later read decides it.
var errOperationUnreadable = errors.New("acceptance: operation record unreadable")

// operationFinished reports whether the journal's operation has a record that
// matches the journal and is terminal, in any journal phase. An absent record,
// or one that names other work, is unfinished. A record that cannot be read
// answers its error. A provider with no store yet, as migration builds, finds
// nothing finished.
func (p *Provider) operationFinished(j *journal) (bool, error) {
	if p.store == nil || j.Receipt == nil {
		return false, nil
	}
	r, err := p.loadOperationRecord(j.Receipt.OperationID)
	if errors.Is(err, job.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return r.State.Terminal() && validateOperationRecord(j, r) == nil, nil
}

// additiveSpec reports whether a work spec an earlier release prepared is the
// spec this release prepares under the additive rule: the spec is payload the
// module above extends, so the current one may hold members the stored one
// lacks, and every stored member keeps its value. Values compare decoded;
// a spec that is not JSON compares byte for byte.
func additiveSpec(stored, current []byte) bool {
	if bytes.Equal(stored, current) {
		return true
	}
	decode := func(b []byte) (any, bool) {
		d := json.NewDecoder(bytes.NewReader(b))
		d.UseNumber()
		var v any
		if d.Decode(&v) != nil || d.Decode(new(any)) != io.EOF {
			return nil, false
		}
		return v, true
	}
	s, ok := decode(stored)
	if !ok {
		return false
	}
	c, ok := decode(current)
	return ok && additiveValue(s, c)
}

func additiveValue(stored, current any) bool {
	switch s := stored.(type) {
	case map[string]any:
		c, ok := current.(map[string]any)
		if !ok {
			return false
		}
		for name, value := range s {
			now, present := c[name]
			if !present || !additiveValue(value, now) {
				return false
			}
		}
		return true
	case []any:
		c, ok := current.([]any)
		if !ok || len(c) != len(s) {
			return false
		}
		for i := range s {
			if !additiveValue(s[i], c[i]) {
				return false
			}
		}
		return true
	case json.Number:
		c, ok := current.(json.Number)
		if !ok {
			return false
		}
		if s == c {
			return true
		}
		a, okA := new(big.Rat).SetString(string(s))
		b, okB := new(big.Rat).SetString(string(c))
		return okA && okB && a.Cmp(b) == 0
	default:
		return stored == current
	}
}

func validateSpec(s api.Submission) error {
	if err := ValidateSubmission(s); err != nil {
		return err
	}
	if len(s.Identity.Key) > 1024 || len(s.Identity.HistoryEpoch) > 1024 || len(s.Kind) > 256 || len(s.RequiredGuarantees) > 64 || len(s.Spec) > MaxSpecBytes {
		return fmt.Errorf("acceptance: submission limit exceeded")
	}
	for _, g := range s.RequiredGuarantees {
		if len(g) > 256 {
			return fmt.Errorf("acceptance: guarantee limit exceeded")
		}
	}
	r := job.Record{ID: "validation", Kind: s.Kind, Spec: s.Spec, State: job.StatePending, CreatedAt: job.At(time.Now()), UpdatedAt: job.At(time.Now())}
	r.Progress.UpdatedAt = r.CreatedAt
	_, err := r.Encode()
	return err
}

func (b *bound) GetHistoryWindow() (api.HistoryWindow, error) {
	if b.scope == "" {
		return api.HistoryWindow{}, &api.ServiceError{Code: api.ServiceErrorCodeForbidden, Message: "caller not authorized"}
	}
	c := b.provider.config
	return api.HistoryWindow{LogicalOwner: c.Owner, HistoryEpoch: c.Epoch, MinimumRetentionMs: c.RetentionMs, ResultRetentionMs: b.provider.resultRetention()}, nil
}
func outcome(word api.AcceptanceOutcome, reason string) api.AcceptanceResult {
	return api.AcceptanceResult{Outcome: word, Reason: reason}
}

// Submit is SubmitWithExtensions with none [JOB-A20].
func (b *bound) Submit(s api.Submission) (api.AcceptanceResult, error) {
	return b.submit(s, nil)
}

// SubmitWithExtensions decides as Submit does, and keeps the extensions the
// kind declares settable at submission. A Submit and a SubmitWithExtensions
// of one identity are one request [JOB-A20].
func (b *bound) SubmitWithExtensions(r api.SubmissionWithExtensions) (api.AcceptanceResult, error) {
	return b.submit(r.Submission, r.Extensions)
}

func (b *bound) submit(s api.Submission, extensions map[string]api.Raw) (api.AcceptanceResult, error) {
	if b.scope == "" {
		return outcome(api.AcceptanceOutcomeForbidden, "caller not authorized"), nil
	}
	if err := validateSpec(s); err != nil {
		return outcome(api.AcceptanceOutcomeInvalid, "invalid or oversized job submission"), nil
	}
	if err := validExtensions(extensions); err != nil {
		return outcome(api.AcceptanceOutcomeInvalid, "invalid submission extensions"), nil
	}
	// Snapshot caller memory before retaining arguments in a transaction.
	s.Spec = slices.Clone(s.Spec)
	s.RequiredGuarantees = slices.Clone(s.RequiredGuarantees)
	// The label and the extensions are outside JOB-A2 equality. The label
	// leaves the arguments here, and both are stored beside them once, at
	// acceptance [JOB-A12, JOB-A20].
	label := b.provider.label(s, extensions)
	s.Label = ""
	return b.resolve(s.Identity, &s, label)
}
func (b *bound) Reconcile(id api.RequestIdentity) (api.AcceptanceResult, error) {
	if b.scope == "" {
		return outcome(api.AcceptanceOutcomeForbidden, "caller not authorized"), nil
	}
	return b.resolve(id, nil, storedLabel{})
}

// storedLabel is what a new acceptance stores beside the arguments: the
// display label [JOB-A12] and the declared submission extensions [JOB-A20].
type storedLabel struct {
	text       string
	derived    bool
	extensions map[string]json.RawMessage
}

// label chooses the stored label for a validated submission: the caller's
// trimmed label, or else one the executor derives within the same limits. It
// also keeps the submission extensions the kind declares.
func (p *Provider) label(s api.Submission, submitted map[string]api.Raw) storedLabel {
	extensions := p.submitted(s.Kind, submitted)
	//unchecked: a failed normalize just leaves text empty, which the check below already treats as "derive one instead"
	if text, _ := NormalizeLabel(s.Label); text != "" {
		return storedLabel{text: text, extensions: extensions}
	}
	deriver, ok := p.executor.(LabelDeriver)
	if !ok {
		return storedLabel{extensions: extensions}
	}
	text, err := NormalizeLabel(deriver.DeriveLabel(s.Kind, bytes.Clone(s.Spec)))
	if err != nil || text == "" {
		return storedLabel{extensions: extensions}
	}
	return storedLabel{text: text, derived: true, extensions: extensions}
}

// submitted keeps the extensions of a validated submission that its kind's
// executor declares settable at submission, and drops every other with one
// log line naming the dropped keys [JOB-A20]. A name of the job layer's own
// is never kept, whatever an executor declares.
func (p *Provider) submitted(kind string, extensions map[string]api.Raw) map[string]json.RawMessage {
	if len(extensions) == 0 {
		return nil
	}
	var declared []string
	if d, ok := p.executor.(ExtensionDeclarer); ok {
		declared = d.SubmitExtensions(kind)
	}
	kept := map[string]json.RawMessage{}
	var dropped []string
	for _, name := range slices.Sorted(maps.Keys(extensions)) {
		if slices.Contains(declared, name) && !strings.HasPrefix(name, "abstraction.job/") {
			kept[name] = json.RawMessage(extensions[name])
			continue
		}
		dropped = append(dropped, name)
	}
	if len(dropped) > 0 {
		p.reportError(fmt.Errorf("acceptance: a %s submission's undeclared extensions were dropped: %s", kind, strings.Join(dropped, ", ")))
	}
	if len(kept) == 0 {
		return nil
	}
	return kept
}

// validStoredExtensions checks a journal's stored extensions against the
// JOB-A20 bounds.
func validStoredExtensions(extensions map[string]json.RawMessage) error {
	if len(extensions) == 0 {
		return nil
	}
	raw := make(map[string]api.Raw, len(extensions))
	for name, value := range extensions {
		if strings.HasPrefix(name, "abstraction.job/") {
			return fmt.Errorf("acceptance: invalid recovery extensions")
		}
		raw[name] = api.Raw(value)
	}
	if validExtensions(raw) != nil {
		return fmt.Errorf("acceptance: invalid recovery extensions")
	}
	return nil
}

// applySubmitted carries a journal's submission extensions into its
// operation record, named in content and never critical [JOB-A20].
func applySubmitted(r *job.Record, j *journal) error {
	for _, name := range slices.Sorted(maps.Keys(j.Extensions)) {
		if err := r.SetSubmitted(name, j.Extensions[name]); err != nil {
			return err
		}
	}
	return nil
}

func (b *bound) resolve(id api.RequestIdentity, s *api.Submission, label storedLabel) (api.AcceptanceResult, error) {
	// Revalidation may lose to another admitted reservation/materialization.
	// Re-read complete evidence outside the root lock; contention never creates
	// a second operation or turns unreadable evidence into an empty namespace.
	for range 16 {
		v, err := b.resolveOnce(id, s, label)
		if !errors.Is(err, errOwnershipChanged) {
			return v, err
		}
	}
	return outcome(api.AcceptanceOutcomeUnknown, "ownership evidence remained busy"), nil
}

func (b *bound) resolveOnce(id api.RequestIdentity, s *api.Submission, label storedLabel) (api.AcceptanceResult, error) {
	p := b.provider
	if id.Key == "" || len(id.Key) > 1024 || id.HistoryEpoch == "" || id.Attempt < 0 {
		return outcome(api.AcceptanceOutcomeInvalid, "request identity required"), nil
	}
	// Unknown/old epochs are never fresh namespaces eligible for acceptance.
	if id.HistoryEpoch != p.config.Epoch {
		return outcome(api.AcceptanceOutcomeUnknown, "history epoch unavailable"), nil
	}
	snapshot, err := b.ownershipSnapshot(id)
	if errors.Is(err, errOwnershipConflict) {
		return outcome(api.AcceptanceOutcomeKeyConflict, "conflicting retained ownership occurrences"), nil
	}
	if errors.Is(err, errJournalSetAside) {
		return outcome(api.AcceptanceOutcomeUnknown, "request journal is set aside for repair"), nil
	}
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("snapshot", err)), nil
	}
	selected := *b
	selected.scope = snapshot.scope
	b = &selected
	path := p.requestPath(b.scope, id)
	if inSet, err := p.completePendingSet(path); err != nil {
		p.reportError(err)
		return outcome(api.AcceptanceOutcomeUnavailable, "prepared set completion unavailable"), nil
	} else if inSet {
		// The identity belongs to a set: its journal now answers [JOB-Y2].
		return api.AcceptanceResult{}, errOwnershipChanged
	}
	if err := regularFile(path); err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("journal", err)), nil
	}
	var eligibility api.AcceptanceResult
	if id.Attempt > 0 {
		eligibility = AttemptEligibility(id, s, b.attemptEvidence(id))
	}
	if id.Attempt > 0 && eligibility.Outcome == 0 {
		// A journal with a nonzero attempt needs the storage feature first, so an
		// older provider's storage check refuses the store by name.
		if err := p.ensureFeature(StorageFeatureAttempts); err != nil {
			return outcome(api.AcceptanceOutcomeUnknown, "owner storage feature unavailable"), nil
		}
		if err := p.crashPoint("after-storage-feature"); err != nil {
			return outcome(api.AcceptanceOutcomeUnknown, "acceptance reply unavailable"), nil
		}
	}
	if label.text != "" {
		// A labelled journal needs its storage feature first, as attempts do.
		if err := p.ensureFeature(StorageFeatureLabels); err != nil {
			return outcome(api.AcceptanceOutcomeUnknown, "owner storage feature unavailable"), nil
		}
	}
	if len(label.extensions) != 0 {
		if err := p.ensureFeature(StorageFeatureExtensions); err != nil {
			return outcome(api.AcceptanceOutcomeUnknown, "owner storage feature unavailable"), nil
		}
	}
	if s != nil && (id.Attempt == 0 || eligibility.Outcome == 0) {
		if refused, ok := b.checkAdmission(id, *s); ok {
			return refused, nil
		}
	}
	if b.binding.Subject != nil && (s != nil || p.canonicalSubjects) {
		if err := p.ensureFeature(StorageFeatureSubjects); err != nil {
			return outcome(api.AcceptanceOutcomeUnknown, "owner storage feature unavailable"), nil
		}
	}
	operationID := job.NewID()
	var accepted []string
	var acceptanceErr error
	if s != nil {
		accepted, acceptanceErr = p.acceptedGuarantees(s.RequiredGuarantees)
	}
	var preparedWork []byte
	var preparedRequires []string
	var prepareErr error
	// Retained ownership answers through its journal. Only an absent identity
	// may prepare a new operation; a sealed identity never reaches preparation.
	if s != nil && p.executor != nil && acceptanceErr == nil && snapshot.journals[path] == nil {
		binding := b.binding
		binding.Scope = b.scope
		preparedWork, preparedRequires, prepareErr = p.prepareBinding(binding, operationID, *s)
	}
	unlock, err := p.lockAdmission()
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, "owner admission lock unavailable"), nil
	}
	if err = p.checkCanonicalAdmission(); err == nil {
		err = snapshot.unchanged(p)
	}
	if err != nil {
		unlock()
		if errors.Is(err, errOwnershipChanged) {
			return api.AcceptanceResult{}, err
		}
		return outcome(api.AcceptanceOutcomeUnknown, "owner ownership admission unavailable"), nil
	}
	var j *journal
	err = cas.Change(path, func(cur []byte) ([]byte, error) {
		if !bytes.Equal(cur, snapshot.raw[path]) {
			return nil, errOwnershipChanged
		}
		if cur != nil {
			j = snapshot.journals[path]
			if j == nil {
				return nil, errors.New("acceptance: reservation journal unavailable")
			}
			return cur, nil
		}
		if eligibility.Outcome != 0 {
			return nil, errIneligibleAttempt
		}
		j = &journal{Version: p.config.Version, Scope: b.scope, Identity: id, Phase: "sealed", Reason: "identity sealed before acceptance"}
		if snapshot.all {
			j.OwnershipProfile = nativeOwnershipProfile
			subject := *b.binding.Subject
			j.Subject, j.SubjectOrigin, j.SubjectEvidence = &subject, b.binding.Origin, b.binding.Evidence
		}
		if s != nil {
			if acceptanceErr != nil {
				j.Reason = acceptanceErr.Error()
				return json.Marshal(j)
			}
			if p.executor != nil {
				work, requires, err := preparedWork, preparedRequires, prepareErr
				if err != nil || len(work) > MaxSpecBytes || !json.Valid(work) {
					j.Reason = "configured executor refused this work"
					return json.Marshal(j)
				}
				j.WorkSpec = bytes.Clone(work)
				j.WorkRequires = slices.Clone(requires)
			}
			j.Phase = "prepared"
			if b.binding.Subject != nil {
				subject := *b.binding.Subject
				j.Subject, j.SubjectOrigin, j.SubjectEvidence = &subject, b.binding.Origin, b.binding.Evidence
			}
			j.Arguments = s
			j.Label, j.LabelDerived = label.text, label.derived
			j.Extensions = label.extensions
			j.Receipt = &api.Receipt{Identity: id, LogicalOwner: p.config.Owner, OperationID: operationID, AcceptedGuarantees: accepted, HistoryRetentionMs: p.config.RetentionMs}
		}
		return json.Marshal(j)
	})
	unlock() // No executor, materialization or effect work under root admission lock.
	if errors.Is(err, errOwnershipChanged) {
		return api.AcceptanceResult{}, err
	}
	if errors.Is(err, errIneligibleAttempt) {
		return eligibility, nil
	}
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("reservation", err)), nil
	}
	if j.Scope != b.scope || j.Identity != id {
		return outcome(api.AcceptanceOutcomeUnknown, "owner evidence mismatch"), nil
	}
	if err := p.indexJournal(path, j); err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("index", err)), nil
	}
	// A rights refusal is no result of the work: the same request submitted
	// again is decided again and, when it is now permitted, runs again under
	// this identity [JOB-A19].
	if s != nil && j.Phase == "published" && j.Receipt != nil && j.Arguments != nil && ReconcileEvidence(b.scope, p.config.Owner, id, s, Evidence{CallerScope: j.Scope, Identity: j.Identity, Arguments: j.Arguments, Receipt: j.Receipt, HistoryAvailable: true}).Outcome == api.AcceptanceOutcomeAccepted {
		next, refused := b.rerunRefused(path, j, *s)
		if refused != nil {
			return *refused, nil
		}
		j = next
	}
	v := ReconcileEvidence(b.scope, p.config.Owner, id, s, Evidence{CallerScope: j.Scope, Identity: j.Identity, Arguments: j.Arguments, Receipt: j.Receipt, HistoryAvailable: true, SealedNonAcceptance: j.Phase == "sealed"})
	if j.Phase == "sealed" {
		v.Reason = j.Reason
	}
	if v.Outcome != api.AcceptanceOutcomeAccepted {
		return v, nil
	}
	if err := p.crashPoint("after-journal"); err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, "acceptance reply unavailable"), nil
	}
	if err := p.materialize(path); err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, "accepted operation recovery unavailable"), nil
	}
	if err := p.crashPoint("before-reply"); err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, "acceptance reply unavailable"), nil
	}
	return v, nil
}

// checkAdmission asks the executor about a submission whose identity has no
// journal and whose guarantees the provider supports [JOB-A16]. A refusal
// returns with no journal, seal or receipt. When the identity gains a journal
// while the executor decides, the journal answers instead.
func (b *bound) checkAdmission(id api.RequestIdentity, s api.Submission) (api.AcceptanceResult, bool) {
	p := b.provider
	before, err := b.ownershipSnapshot(id)
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("before", err)), true
	}
	if before.journals[p.requestPath(before.scope, id)] != nil {
		return api.AcceptanceResult{}, false
	}
	refused, ok := b.admission(s)
	if !ok {
		return api.AcceptanceResult{}, false
	}
	after, err := b.ownershipSnapshot(id)
	if errors.Is(err, errOwnershipConflict) {
		return outcome(api.AcceptanceOutcomeKeyConflict, "conflicting retained ownership occurrences"), true
	}
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("after", err)), true
	}
	if after.journals[p.requestPath(after.scope, id)] != nil {
		return api.AcceptanceResult{}, false
	}
	// Linearize the no-journal refusal against both namespace reservations.
	// The callback and journal validation above run outside this lock.
	unlock, err := p.lockAdmission()
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, "owner admission lock unavailable"), true
	}
	if err = p.checkCanonicalAdmission(); err == nil {
		err = after.unchanged(p)
	}
	unlock()
	if errors.Is(err, errOwnershipChanged) {
		return api.AcceptanceResult{}, false
	}
	if err != nil {
		return outcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("recheck", err)), true
	}
	return refused, true
}

// admission asks the executor about s and reports its refusal, if any
// [JOB-A16]. It reads no journal.
func (b *bound) admission(s api.Submission) (api.AcceptanceResult, bool) {
	p := b.provider
	checker, ok := p.executor.(AdmissionChecker)
	if !ok {
		return api.AcceptanceResult{}, false
	}
	if _, err := p.acceptedGuarantees(s.RequiredGuarantees); err != nil {
		return api.AcceptanceResult{}, false
	}
	extra := executorGuarantees(s.RequiredGuarantees)
	word, reason := api.AcceptanceOutcomeAccepted, ""
	if b.binding.Subject != nil {
		if subjectChecker, ok := p.executor.(SubjectAdmissionChecker); ok {
			word, reason = subjectChecker.CheckSubjectAdmission(b.callContext(), b.binding, s.Kind, bytes.Clone(s.Spec), extra)
		} else {
			word, reason = checker.CheckAdmission(b.callContext(), b.scope, s.Kind, bytes.Clone(s.Spec), extra)
		}
	} else {
		word, reason = checker.CheckAdmission(b.callContext(), b.scope, s.Kind, bytes.Clone(s.Spec), extra)
	}
	if word != api.AcceptanceOutcomeInvalid && word != api.AcceptanceOutcomeForbidden && word != api.AcceptanceOutcomeUnavailable {
		return api.AcceptanceResult{}, false
	}
	if reason == "" || len(reason) > 1024 || !utf8.ValidString(reason) {
		reason = "the executor refused this submission"
	}
	return outcome(word, reason), true
}

func (p *Provider) crashPoint(point string) error {
	if p.fault != nil {
		return p.fault(point)
	}
	return nil
}
func (p *Provider) materialize(path string) error {
	if err := regularFile(path); err != nil {
		return err
	}
	// The same CAS journal lock spans lookup, insertion and published transition.
	// A reconciling process cannot seal a prepared admission or allocate another ID.
	// The account units list a journal once it is published (JOB-N4).
	defer p.advanceInventory()
	return cas.ChangeLimit(path, maxOperationRecordBytes, func(cur []byte) ([]byte, error) {
		j, err := p.decodeJournal(cur)
		if errors.Is(err, errJournalProfile) || errors.Is(err, errOperationUnreadable) {
			// Neither is a fault in this journal.
			return nil, err
		}
		if err != nil {
			return nil, recordFault{err}
		}
		if j.Phase == "sealed" {
			return cur, nil
		}
		r, err := p.loadOperationRecord(j.Receipt.OperationID)
		if errors.Is(err, job.ErrNotFound) && j.Phase == "prepared" {
			record := job.Record{ID: j.Receipt.OperationID, Kind: j.Arguments.Kind, Spec: j.workSpec(), Requires: slices.Clone(j.WorkRequires)}
			if err = applyRelations(&record, j); err != nil {
				return nil, recordFault{err}
			}
			if err = applySubmitted(&record, j); err != nil {
				return nil, recordFault{err}
			}
			_, err = p.store.Submit(record)
			if err != nil {
				return nil, err
			}
			if err = p.crashPoint("after-job"); err != nil {
				return nil, err
			}
			r, err = p.loadOperationRecord(j.Receipt.OperationID)
		}
		if errors.Is(err, job.ErrNotFound) {
			// A published journal whose operation record is gone
			// contradicts it.
			return nil, recordFault{err}
		}
		if err != nil {
			return nil, err
		}
		if err := validateOperationRecord(j, r); err != nil {
			return nil, recordFault{err}
		}
		if j.Phase == "published" {
			return cur, nil
		}
		j.Phase = "published"
		return json.Marshal(j)
	})
}

// validateOperationRecord binds every observation to the immutable admission
// evidence, whether recovery required the journal lock or was already published.
func validateOperationRecord(j *journal, r *job.Record) error {
	var a, c bytes.Buffer
	if json.Compact(&a, r.Spec) != nil || json.Compact(&c, j.workSpec()) != nil || r.ID != j.Receipt.OperationID || r.Kind != j.Arguments.Kind || !bytes.Equal(a.Bytes(), c.Bytes()) || !slices.Equal(r.Requires, j.WorkRequires) || !relationsMatch(j, r) {
		return fmt.Errorf("acceptance: operation does not match admission")
	}
	return nil
}

func (b *bound) CancelWork(id api.RequestIdentity) (api.CancellationResult, error) {
	if b.scope == "" {
		return api.CancellationResult{Outcome: api.CancellationOutcomeForbidden}, nil
	}
	v, err := b.Reconcile(id)
	if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
		return api.CancellationResult{Outcome: api.CancellationOutcomeUnknown}, nil
	}
	_, err = b.provider.store.SetIntent(v.Receipt.OperationID, job.WantCancel, b.scope)
	staged := errors.Is(err, job.ErrTerminal) && b.provider.cancelStagedMember(v.Receipt.OperationID)
	if err == nil || errors.Is(err, job.ErrTerminal) {
		// A cancel right on a parent covers its children, and cancelling a
		// group member cancels the group [JOB-Y9]. A descendant left
		// uncancelled fails the cancel; asking again cancels the rest.
		if cascadeErr := b.provider.cascadeCancel(v.Receipt.OperationID, b.scope); cascadeErr != nil {
			b.provider.reportError(cascadeErr)
			return api.CancellationResult{Outcome: api.CancellationOutcomeUnavailable}, nil
		}
	}
	if staged {
		// A staged member reads running until its group commits [JOB-Y5];
		// its cancellation failed the open group.
		return api.CancellationResult{Outcome: api.CancellationOutcomeRequested}, nil
	}
	if errors.Is(err, job.ErrTerminal) {
		return api.CancellationResult{Outcome: api.CancellationOutcomeAlreadyTerminal}, nil
	}
	if err != nil {
		return api.CancellationResult{Outcome: api.CancellationOutcomeUnknown}, nil
	}
	return api.CancellationResult{Outcome: api.CancellationOutcomeRequested}, nil
}
