package acceptanceprovider

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	cas "github.com/openabstractions/abstraction-cas/go"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Richer jobs (ruling 2026-11-22 section 4; CONTRACT.md JOB-Y1 to JOB-Y9):
// parents and children, dependencies and groups, admitted together by
// SubmitSet and observed through Children and Tree.

// StorageFeatureSets marks a store holding set journals, group records and
// journals that name a parent, dependencies or a group. An older provider
// refuses the store by name instead of running a group member alone.
const StorageFeatureSets = "abstraction.job/journal-sets@1"

// StorageFeatureSetLabels marks a store whose set journals and group records
// hold a group's display label [JOB-Y11].
const StorageFeatureSetLabels = "abstraction.job/set-labels@1"

const (
	// MaxSetMembers bounds one SubmitSet.
	MaxSetMembers = 64
	// MaxTreeNodes bounds one Tree answer and every walk of a subtree.
	MaxTreeNodes = 256
	// childrenPage is the number of children one Children page carries.
	childrenPage = 64

	setAbandoned    = "abandoned"
	groupOpen       = "open"
	groupCommitting = "committing"
	groupCommitted  = "committed"
	groupFailed     = "failed"

	// treeIntentBy names the provider as the author of a cascaded cancel.
	treeIntentBy = "abstraction.job/tree"
	// viewWaiting is an in-memory marker on a viewed record; it is never written.
	viewWaiting = "abstraction.job/view-waiting"
)

// GroupPublisher is an optional executor hook run once per member when its
// group commits. It must be idempotent: recovery after a crash runs it again
// for a member whose publication was not yet recorded [JOB-Y5].
type GroupPublisher interface {
	PublishMember(ctx context.Context, record *job.Record) error
}

// setRequest is a member's relations as the caller wrote them, kept for
// replay equality.
type setRequest struct {
	Parent string   `json:",omitempty"`
	After  []string `json:",omitempty"`
	On     string   `json:",omitempty"`
}

// setJournal is the write-ahead record of one admitted set. Written before any
// member journal, it is the set's single admission point: recovery writes the
// member journals it carries and materializes them [JOB-Y2].
type setJournal struct {
	Version int
	Phase   string
	Scope   string
	Group   string `json:",omitempty"`
	// Label is the group's display label, stored once at acceptance and
	// outside replay equality [JOB-Y11].
	Label    string `json:",omitempty"`
	Requests []setRequest
	// Members holds each member's journal file name and its bytes as written.
	Members []setEntry
}

type setEntry struct {
	Name    string
	Journal []byte
}

// groupRecord is the write-ahead group record [JOB-Y5]. Members never change.
type groupRecord struct {
	Version   int
	ID        string
	Scope     string
	Members   []string
	State     string
	Published []string `json:",omitempty"`
	Cause     string   `json:",omitempty"`
	// Label is the set's display label [JOB-Y11]. It is never a rights
	// resource and never logged.
	Label string `json:",omitempty"`
}

func (p *Provider) setsDir() string   { return filepath.Join(p.root, "acceptance", "sets") }
func (p *Provider) groupsDir() string { return filepath.Join(p.root, "acceptance", "groups") }
func (p *Provider) groupPath(id string) string {
	return filepath.Join(p.groupsDir(), id+".json")
}

func setOutcome(word api.AcceptanceOutcome, reason string) api.SetAcceptance {
	return api.SetAcceptance{Outcome: word, Reason: boundedReason(reason), Receipts: []api.Receipt{}}
}

// maxSetReason is SetAcceptance.reason's declared bound in bytes.
const maxSetReason = 4096

// boundedReason cuts a reason to maxSetReason bytes on a character boundary.
func boundedReason(reason string) string {
	if len(reason) <= maxSetReason {
		return reason
	}
	cut := maxSetReason
	for cut > 0 && !utf8.RuneStart(reason[cut]) {
		cut--
	}
	return reason[:cut]
}

// setRef is a parsed reference: a member of the set (member >= 0) or an
// accepted operation id.
type setRef struct {
	member int
	op     string
}

func parseSetRef(s string, n int) (setRef, bool) {
	if rest, ok := strings.CutPrefix(s, "member:"); ok {
		i, err := strconv.Atoi(rest)
		if err != nil || i < 1 || i > n || strconv.Itoa(i) != rest {
			return setRef{}, false
		}
		return setRef{member: i - 1}, true
	}
	if !validOperationID(s) {
		return setRef{}, false
	}
	return setRef{member: -1, op: s}, true
}

type plannedMember struct {
	submission api.Submission
	label      storedLabel
	parent     *setRef
	after      []setRef
	on         string
	snapshot   *ownershipSnapshot
	path       string
	opID       string
	work       []byte
	requires   []string
	accepted   []string
}

func (b *bound) SubmitSet(set api.JobSet) (api.SetAcceptance, error) {
	return b.submitSet(set, "", nil)
}

func (b *bound) submitSet(set api.JobSet, offerKey string, recheck func() error) (api.SetAcceptance, error) {
	for range 16 {
		v, err := b.submitSetOnce(set, offerKey, recheck)
		if !errors.Is(err, errOwnershipChanged) {
			v.Reason = boundedReason(v.Reason)
			return v, err
		}
	}
	return setOutcome(api.AcceptanceOutcomeUnknown, "ownership evidence remained busy"), nil
}

func (b *bound) submitSetOnce(set api.JobSet, offerKey string, recheck func() error) (api.SetAcceptance, error) {
	p := b.provider
	if b.scope == "" {
		return setOutcome(api.AcceptanceOutcomeForbidden, "caller not authorized"), nil
	}
	if p.executor == nil {
		return setOutcome(api.AcceptanceOutcomeInvalid, "this provider runs no work"), nil
	}
	n := len(set.Members)
	if n == 0 || n > MaxSetMembers {
		return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("a set has 1 to %d members", MaxSetMembers)), nil
	}
	setLabel, err := NormalizeLabel(set.Label)
	if err != nil {
		return setOutcome(api.AcceptanceOutcomeInvalid, "the set's label is not one line of at most 256 bytes"), nil
	}
	plan := make([]plannedMember, n)
	keys := map[string]bool{}
	requests := make([]setRequest, n)
	for i, m := range set.Members {
		s := m.Submission
		if err := validateSpec(s); err != nil {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: invalid or oversized job submission", i+1)), nil
		}
		id := s.Identity
		if id.Key == "" || len(id.Key) > 1024 || id.HistoryEpoch == "" || id.Attempt != 0 {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: a first-attempt request identity is required", i+1)), nil
		}
		if id.HistoryEpoch != p.config.Epoch {
			return setOutcome(api.AcceptanceOutcomeUnknown, "history epoch unavailable"), nil
		}
		if keys[id.Key] {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d repeats another member's key", i+1)), nil
		}
		keys[id.Key] = true
		s.Spec = slices.Clone(s.Spec)
		s.RequiredGuarantees = slices.Clone(s.RequiredGuarantees)
		if err := validExtensions(m.Extensions); err != nil {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: invalid submission extensions", i+1)), nil
		}
		plan[i].label = p.label(s, m.Extensions)
		if i < len(b.memberExtensions) && len(b.memberExtensions[i]) > 0 {
			kept := maps.Clone(plan[i].label.extensions)
			if kept == nil {
				kept = map[string]json.RawMessage{}
			}
			maps.Copy(kept, b.memberExtensions[i])
			plan[i].label.extensions = kept
		}
		s.Label = ""
		plan[i].submission = s
		requests[i] = setRequest{Parent: m.Parent, After: slices.Clone(m.After)}
		if m.On != 0 {
			requests[i].On = m.On.String()
		}
		if m.Parent != "" {
			ref, ok := parseSetRef(m.Parent, n)
			if !ok || ref.member == i {
				return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: invalid parent", i+1)), nil
			}
			plan[i].parent = &ref
		}
		if len(m.After) > job.MaxAfter {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: too many dependencies", i+1)), nil
		}
		seen := map[string]bool{}
		for _, raw := range m.After {
			ref, ok := parseSetRef(raw, n)
			if !ok || ref.member == i || seen[raw] {
				return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: invalid dependency", i+1)), nil
			}
			seen[raw] = true
			plan[i].after = append(plan[i].after, ref)
		}
		switch m.On {
		case 0:
		case api.DependencyOnComplete:
			plan[i].on = job.AfterComplete
		case api.DependencyOnTerminal:
			plan[i].on = job.AfterTerminal
		default:
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: on is complete or terminal", i+1)), nil
		}
		if m.On != 0 && len(m.After) == 0 {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: on needs dependencies", i+1)), nil
		}
	}
	if setCycle(plan) {
		return setOutcome(api.AcceptanceOutcomeInvalid, "the set's parents or dependencies form a cycle"), nil
	}
	// Every existing operation a member names must be this caller's own
	// [JOB-Y8]. Knowing an id grants nothing. No pass retires an operation
	// between this check and the members' index.
	p.relationMu.RLock()
	defer p.relationMu.RUnlock()
	for i := range plan {
		refs := slices.Clone(plan[i].after)
		if plan[i].parent != nil {
			refs = append(refs, *plan[i].parent)
		}
		for _, ref := range refs {
			if ref.member >= 0 {
				continue
			}
			if word, reason := b.checkExisting(ref.op, plan[i].parent != nil && *plan[i].parent == ref); word != 0 {
				return setOutcome(word, fmt.Sprintf("member %d: %s", i+1, reason)), nil
			}
		}
	}
	// Ownership: every member identity is fresh, or the whole set is a replay.
	existing := false
	for i := range plan {
		snapshot, err := b.ownershipSnapshot(plan[i].submission.Identity)
		if errors.Is(err, errOwnershipConflict) {
			return setOutcome(api.AcceptanceOutcomeKeyConflict, "conflicting retained ownership occurrences"), nil
		}
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("members", err)), nil
		}
		plan[i].snapshot = snapshot
		plan[i].path = p.requestPath(snapshot.scope, plan[i].submission.Identity)
		for _, j := range snapshot.journals {
			if j != nil && j.Identity == plan[i].submission.Identity {
				existing = true
			}
		}
		if regularFile(plan[i].path) != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, "owner recovery evidence unavailable"), nil
		}
	}
	setPath := p.setPath(plan[0].snapshot.scope, plan)
	readSet := cas.Read
	if offerKey != "" {
		scope, err := canonicalSubjectScope(b.binding)
		if err != nil || !p.canonicalSubjects {
			return setOutcome(api.AcceptanceOutcomeUnknown, "offer acceptance evidence unavailable"), nil
		}
		setPath = p.offerDownloadSetPath(scope, offerKey)
		readSet = func(path string) ([]byte, error) {
			return cas.ReadLimitContext(b.callContext(), path, maxOfferDownloadSetBytes)
		}
	}
	if regularFile(setPath) != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, "owner recovery evidence unavailable"), nil
	}
	if raw, err := readSet(setPath); err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("setjournal", err)), nil
	} else if raw != nil {
		return b.replaySet(setPath, raw, plan, requests, set.Group)
	}
	if existing {
		return setOutcome(api.AcceptanceOutcomeKeyConflict, "a member's request identity was accepted outside this set"), nil
	}
	// Admission, guarantees and preparation, for every member before any
	// journal: one refusal admits none [JOB-Y2].
	for i := range plan {
		s := plan[i].submission
		if refused, ok := b.admission(s); ok {
			return api.SetAcceptance{Outcome: refused.Outcome, Reason: fmt.Sprintf("member %d: %s", i+1, refused.Reason), Receipts: []api.Receipt{}}, nil
		}
		accepted, err := p.acceptedGuarantees(s.RequiredGuarantees)
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: %s", i+1, err.Error())), nil
		}
		plan[i].accepted = accepted
		plan[i].opID = job.NewID()
		binding := b.binding
		binding.Scope = b.scope
		work, requires, err := p.prepareBinding(binding, plan[i].opID, s)
		if err != nil || len(work) > MaxSpecBytes || !json.Valid(work) {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: the configured executor refused this work", i+1)), nil
		}
		plan[i].work, plan[i].requires = work, requires
	}
	features := []string{StorageFeatureSets}
	if offerKey != "" {
		features = append(features, storageFeatureOfferMembers)
	}
	if setLabel != "" && !set.Group {
		// A label names a group; a set without one drops it [JOB-Y11].
		p.reportError(errors.New("acceptance: a set without a group dropped its label"))
		setLabel = ""
	}
	if setLabel != "" {
		features = append(features, StorageFeatureSetLabels)
	}
	if b.binding.Subject != nil {
		features = append(features, StorageFeatureSubjects)
	}
	for i := range plan {
		if plan[i].label.text != "" {
			features = append(features, StorageFeatureLabels)
			break
		}
	}
	for i := range plan {
		if len(plan[i].label.extensions) != 0 {
			features = append(features, StorageFeatureExtensions)
			break
		}
	}
	for _, f := range features {
		if err := p.ensureFeature(f); err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, "owner storage feature unavailable"), nil
		}
	}
	groupID := ""
	if set.Group {
		groupID = job.NewID()
	}
	sj := setJournal{Version: 1, Phase: "prepared", Scope: plan[0].snapshot.scope, Group: groupID, Label: setLabel, Requests: requests}
	journals := make([]*journal, len(plan))
	for i := range plan {
		pm := &plan[i]
		j := &journal{Version: p.config.Version, Scope: pm.snapshot.scope, Identity: pm.submission.Identity, Phase: "prepared"}
		if pm.snapshot.all || b.binding.Subject != nil {
			subject := *b.binding.Subject
			j.Subject, j.SubjectOrigin, j.SubjectEvidence = &subject, b.binding.Origin, b.binding.Evidence
		}
		if pm.snapshot.all {
			j.OwnershipProfile = nativeOwnershipProfile
		}
		args := pm.submission
		j.Arguments = &args
		j.WorkSpec, j.WorkRequires = bytes.Clone(pm.work), slices.Clone(pm.requires)
		j.Label, j.LabelDerived = pm.label.text, pm.label.derived
		j.Extensions = pm.label.extensions
		j.Receipt = &api.Receipt{Identity: pm.submission.Identity, LogicalOwner: p.config.Owner, OperationID: pm.opID, AcceptedGuarantees: pm.accepted, HistoryRetentionMs: p.config.RetentionMs}
		resolve := func(ref setRef) string {
			if ref.member >= 0 {
				return plan[ref.member].opID
			}
			return ref.op
		}
		if pm.parent != nil {
			j.Parent = resolve(*pm.parent)
		}
		for _, ref := range pm.after {
			j.After = append(j.After, resolve(ref))
		}
		j.AfterOn = pm.on
		j.Group = groupID
		j.Set = filepath.Base(setPath)
		j.OfferDownload = offerKey != ""
		raw, err := json.Marshal(j)
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("setread", err)), nil
		}
		if _, err := p.decodeJournal(raw); err != nil {
			return setOutcome(api.AcceptanceOutcomeInvalid, fmt.Sprintf("member %d: %v", i+1, err)), nil
		}
		journals[i] = j
		sj.Members = append(sj.Members, setEntry{Name: filepath.Base(pm.path), Journal: raw})
	}
	encoded, err := json.Marshal(sj)
	if err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("setchange", err)), nil
	}
	if err := os.MkdirAll(p.setsDir(), 0700); err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("setplan", err)), nil
	}
	lock := p.lockAdmission
	if recheck != nil {
		if err := recheck(); err != nil {
			return setOutcome(api.AcceptanceOutcomeUnavailable, policyUnavailableReason), nil
		}
		lock = func() (func(), error) {
			return cas.LockContext(b.callContext(), filepath.Join(p.root, "acceptance", "admission"), false)
		}
	}
	unlock, err := lock()
	if err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, "owner admission lock unavailable"), nil
	}
	err = p.checkCanonicalAdmission()
	for i := range plan {
		if err == nil {
			err = plan[i].snapshot.unchanged(p)
		}
	}
	if err == nil {
		propose := func(cur []byte) ([]byte, error) {
			if cur != nil {
				return nil, errOwnershipChanged
			}
			return encoded, nil
		}
		if recheck == nil {
			err = cas.Change(setPath, propose)
		} else {
			ctx := cas.WithCommitCheck(b.callContext(), recheck)
			err = cas.ChangeLimitContext(ctx, setPath, maxOfferDownloadSetBytes, propose)
		}
	}
	if err == nil {
		p.holdSet(setPath, &sj)
		err = p.crashPoint("after-set-journal")
	}
	if err == nil {
		err = p.writeSetMembers(filepath.Base(setPath), &sj)
	}
	unlock()
	if errors.Is(err, errOwnershipChanged) {
		return api.SetAcceptance{}, err
	}
	if err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, "accepted set recovery unavailable"), nil
	}
	return b.finishSet(setPath, &sj)
}

// checkExisting decides one accepted operation a member names. A parent must
// also still be wanted: a cancelled parent takes no new child.
func (b *bound) checkExisting(op string, parent bool) (api.AcceptanceOutcome, string) {
	p := b.provider
	p.subjectsMu.RLock()
	record, found := p.subjects[op]
	p.subjectsMu.RUnlock()
	// An unknown operation and another program's read alike, so a refusal
	// tells nothing about operations the caller does not own [JOB-Y8].
	const notOwn = "names an operation that is not the caller's own"
	if !found {
		return api.AcceptanceOutcomeForbidden, notOwn
	}
	j, err := p.indexedJournal(op, record)
	if err != nil {
		return api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("setdir", err)
	}
	if !b.ownsJournal(j) {
		return api.AcceptanceOutcomeForbidden, notOwn
	}
	if !parent {
		return 0, ""
	}
	r, err := p.loadOperationRecord(op)
	if err != nil {
		return api.AcceptanceOutcomeUnknown, "parent operation unavailable"
	}
	if r.State == job.StateCancelled || r.Intent != nil && r.Intent.Want == job.WantCancel {
		return api.AcceptanceOutcomeInvalid, "parent operation was cancelled"
	}
	return 0, ""
}

// setCycle reports a cycle through members' parent or dependency edges.
func setCycle(plan []plannedMember) bool {
	state := make([]int, len(plan))
	var visit func(int) bool
	visit = func(i int) bool {
		if state[i] == 1 {
			return true
		}
		if state[i] == 2 {
			return false
		}
		state[i] = 1
		refs := plan[i].after
		if plan[i].parent != nil {
			refs = append(slices.Clone(refs), *plan[i].parent)
		}
		for _, ref := range refs {
			if ref.member >= 0 && visit(ref.member) {
				return true
			}
		}
		state[i] = 2
		return false
	}
	for i := range plan {
		if visit(i) {
			return true
		}
	}
	return false
}

func (p *Provider) setPath(scope string, plan []plannedMember) string {
	ids := make([]api.RequestIdentity, len(plan))
	for i := range plan {
		ids[i] = plan[i].submission.Identity
	}
	b, err := json.Marshal([]any{scope, "abstraction.job/acceptance@1#SubmitSet", ids})
	if err != nil {
		panic("acceptance: encode set path: " + err.Error())
	}
	h := sha256.Sum256(b)
	return filepath.Join(p.setsDir(), hex.EncodeToString(h[:])+".json")
}

// The same set journal is the sole commit for both consumption and accepted
// work. The separate key domain keeps an ordinary set out of offer recovery.
const offerDownloadDomain = "abstraction.applications/operator@1#ReserveOfferDownload"

// Startup reads set journals with the existing strict recovery-record limit.
const maxOfferDownloadSetBytes = 4*MaxSpecBytes + 16384

func offerDownloadDigest(parts ...string) string {
	raw, _ := json.Marshal(parts) // A slice of strings always encodes.
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (p *Provider) offerDownloadSetPath(scope, key string) string {
	name := offerDownloadDigest(offerDownloadDomain, scope, p.config.Epoch, key)
	return filepath.Join(p.setsDir(), name+".json")
}

func (p *Provider) offerDownloadIdentity(key string, member int) api.RequestIdentity {
	return api.RequestIdentity{
		Key:          "offer-download-" + offerDownloadDigest(offerDownloadDomain, key, strconv.Itoa(member)),
		HistoryEpoch: p.config.Epoch,
	}
}

// AcceptedOfferRequest returns the accepted Download request for this exact
// operation only when the Panel offer set's durable member confirms it.
// The provider gives this local composition function to its delivery owner.
func (p *Provider) AcceptedOfferRequest(ctx context.Context, operation string) ([]byte, bool, error) {
	p.subjectsMu.RLock()
	indexed, found := p.subjects[operation]
	p.subjectsMu.RUnlock()
	if !found || !indexed.offer {
		return nil, false, nil
	}
	invalid := errors.New("acceptance: accepted offer member evidence unavailable")
	j, err := p.indexedJournal(operation, indexed)
	if err != nil {
		return nil, false, err
	}
	if !j.OfferDownload {
		return nil, false, invalid
	}
	setPath := filepath.Join(p.setsDir(), j.Set)
	if err := regularFile(setPath); err != nil {
		return nil, false, err
	}
	raw, err := cas.ReadLimitContext(ctx, setPath, maxOfferDownloadSetBytes)
	if err != nil {
		return nil, false, err
	}
	var sj setJournal
	if strict(raw, &sj) != nil || sj.Version != 1 || sj.Scope != j.Scope || sj.Group != j.Group ||
		(sj.Phase != "prepared" && sj.Phase != "published") || len(sj.Members) == 0 ||
		len(sj.Members) > MaxSetMembers || len(sj.Requests) != len(sj.Members) {
		return nil, false, invalid
	}
	name := filepath.Base(indexed.journalPath)
	var spec []byte
	for _, entry := range sj.Members {
		if entry.Name != name {
			continue
		}
		member, err := p.decodeJournal(entry.Journal)
		if err != nil || spec != nil || !member.OfferDownload || member.Receipt.OperationID != operation ||
			member.Set != j.Set || member.Group != j.Group || member.Scope != j.Scope || member.Identity != j.Identity ||
			*member.Subject != *j.Subject || member.SubjectEvidence != j.SubjectEvidence || !bytes.Equal(member.Arguments.Spec, j.Arguments.Spec) {
			return nil, false, invalid
		}
		spec = member.Arguments.Spec
	}
	if spec == nil {
		return nil, false, invalid
	}
	return spec, true, nil
}

func (b *bound) offerDownloadSet(key string, files []api.Submission, recheck func() error) api.SetAcceptance {
	set := api.JobSet{Group: len(files) > 1}
	for i, file := range files {
		file.Identity = b.provider.offerDownloadIdentity(key, i)
		file.Kind = offerDownloadKind
		member := api.SetMember{Submission: file}
		if i > 0 {
			member.Parent = "member:1"
		}
		set.Members = append(set.Members, member)
	}
	result, err := b.submitSet(set, key, recheck)
	if err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, "offer acceptance evidence unavailable")
	}
	return result
}

// lookupOfferDownload reads the exact WAL without creating a reservation,
// sealing absence, or walking the set directory. The WAL is already accepted
// in its prepared phase and the existing owner recovers missing member files.
func (b *bound) lookupOfferDownload(key string) api.SetAcceptance {
	p := b.provider
	if b.scope == "" || b.binding.Subject == nil || b.binding.Origin != "local" {
		return setOutcome(api.AcceptanceOutcomeForbidden, "caller not authorized")
	}
	unknown := setOutcome(api.AcceptanceOutcomeUnknown, "offer acceptance evidence unavailable")
	scope, err := canonicalSubjectScope(b.binding)
	if err != nil || !p.canonicalSubjects || p.checkCanonicalAdmission() != nil {
		return unknown
	}
	path := p.offerDownloadSetPath(scope, key)
	if regularFile(path) != nil {
		return unknown
	}
	raw, err := cas.ReadLimitContext(b.callContext(), path, maxOfferDownloadSetBytes)
	if err != nil || b.callContext().Err() != nil {
		return unknown
	}
	if raw == nil {
		return setOutcome(api.AcceptanceOutcomeInvalid, "offer_changed")
	}
	var sj setJournal
	if strict(raw, &sj) != nil || sj.Version != 1 || sj.Scope != scope ||
		(sj.Phase != "prepared" && sj.Phase != "published") || len(sj.Members) == 0 ||
		len(sj.Members) > MaxSetMembers || len(sj.Requests) != len(sj.Members) ||
		(len(sj.Members) > 1) != (sj.Group != "") {
		return unknown
	}
	result := setOutcome(api.AcceptanceOutcomeAccepted, "")
	result.Group = sj.Group
	parent := ""
	for i, member := range sj.Members {
		j, err := p.decodeJournal(member.Journal)
		id := p.offerDownloadIdentity(key, i)
		request := sj.Requests[i]
		wantParent := ""
		if i != 0 {
			wantParent = "member:1"
		}
		if err != nil || j.Receipt == nil || j.Arguments == nil || j.Arguments.Kind != offerDownloadKind ||
			j.Identity != id || j.Set != filepath.Base(path) || j.Group != sj.Group || j.Scope != scope ||
			member.Name != filepath.Base(p.requestPath(scope, id)) || !b.ownsJournal(j) ||
			request.Parent != wantParent || j.Parent != parent ||
			len(request.After) != 0 || request.On != "" || len(j.After) != 0 || j.AfterOn != "" {
			return unknown
		}
		if i == 0 {
			parent = j.Receipt.OperationID
		}
		result.Receipts = append(result.Receipts, *j.Receipt)
	}
	return result
}

// replaySet answers a set whose journal exists: the same members with the
// same arguments and relations recover their receipts; anything else is a
// key conflict.
func (b *bound) replaySet(setPath string, raw []byte, plan []plannedMember, requests []setRequest, group bool) (api.SetAcceptance, error) {
	p := b.provider
	var sj setJournal
	if strict(raw, &sj) != nil || len(sj.Members) != len(plan) || len(sj.Requests) != len(plan) || (sj.Group != "") != group {
		return setOutcome(api.AcceptanceOutcomeKeyConflict, "the set was accepted with other members"), nil
	}
	if sj.Phase == setAbandoned {
		return setOutcome(api.AcceptanceOutcomeKeyConflict, "the set could not be completed; submit it under new keys"), nil
	}
	for i, e := range sj.Members {
		j, err := p.decodeJournal(e.Journal)
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("existing", err)), nil
		}
		s := plan[i].submission
		v := ReconcileEvidence(plan[i].snapshot.scope, p.config.Owner, s.Identity, &s, Evidence{CallerScope: j.Scope, Identity: j.Identity, Arguments: j.Arguments, Receipt: j.Receipt, HistoryAvailable: true})
		r := sj.Requests[i]
		if v.Outcome != api.AcceptanceOutcomeAccepted || j.Scope != plan[i].snapshot.scope || r.Parent != requests[i].Parent || !slices.Equal(r.After, requests[i].After) || r.On != requests[i].On {
			return setOutcome(api.AcceptanceOutcomeKeyConflict, "the set was accepted with other arguments"), nil
		}
	}
	if sj.Phase != "published" {
		unlock, err := p.lockAdmission()
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, "owner admission lock unavailable"), nil
		}
		err = p.writeSetMembers(filepath.Base(setPath), &sj)
		unlock()
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, "accepted set recovery unavailable"), nil
		}
	}
	return b.finishSet(setPath, &sj)
}

// writeSetMembers writes the group record and every member journal a set
// journal carries that is not yet on disk. The caller holds the admission
// lock, or is the provider's start.
func (p *Provider) writeSetMembers(name string, sj *setJournal) error {
	if sj.Group != "" && !validOperationID(sj.Group) {
		return errors.New("acceptance: invalid set group")
	}
	if sj.Group != "" {
		g := groupRecord{Version: 1, ID: sj.Group, Scope: sj.Scope, State: groupOpen, Label: sj.Label}
		for _, e := range sj.Members {
			j, err := p.decodeJournal(e.Journal)
			if err != nil {
				return err
			}
			g.Members = append(g.Members, j.Receipt.OperationID)
		}
		if err := os.MkdirAll(p.groupsDir(), 0700); err != nil {
			return err
		}
		raw, err := json.Marshal(g)
		if err != nil {
			return err
		}
		path := p.groupPath(sj.Group)
		if err := regularFile(path); err != nil {
			return err
		}
		if err := cas.Change(path, func(cur []byte) ([]byte, error) {
			if cur != nil {
				return cur, nil
			}
			return raw, nil
		}); err != nil {
			return err
		}
	}
	for i, e := range sj.Members {
		if e.Name != filepath.Base(e.Name) || !strings.HasSuffix(e.Name, ".json") {
			return errors.New("acceptance: invalid set member name")
		}
		path := filepath.Join(p.requests(), e.Name)
		if err := regularFile(path); err != nil {
			return err
		}
		err := cas.Change(path, func(cur []byte) ([]byte, error) {
			if cur == nil {
				return e.Journal, nil
			}
			j, err := p.decodeJournal(cur)
			if err != nil {
				return nil, err
			}
			if j.Set != name {
				return nil, errors.New("acceptance: set member identity taken outside the set")
			}
			return cur, nil
		})
		if err != nil {
			return err
		}
		if i == 0 {
			if err := p.crashPoint("after-first-set-member"); err != nil {
				return err
			}
		}
	}
	return nil
}

// finishSet indexes and materializes every member, marks the set published,
// and returns the receipts in member order.
func (b *bound) finishSet(setPath string, sj *setJournal) (api.SetAcceptance, error) {
	p := b.provider
	out := api.SetAcceptance{Outcome: api.AcceptanceOutcomeAccepted, Group: sj.Group, Receipts: []api.Receipt{}}
	for _, e := range sj.Members {
		path := filepath.Join(p.requests(), e.Name)
		j, err := p.decodeJournal(e.Journal)
		if err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("replay", err)), nil
		}
		if err := p.indexJournal(path, j); err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, p.evidenceUnavailable("finish", err)), nil
		}
		if err := p.materialize(path); err != nil {
			return setOutcome(api.AcceptanceOutcomeUnknown, "accepted operation recovery unavailable"), nil
		}
		out.Receipts = append(out.Receipts, *j.Receipt)
	}
	if err := p.publishSet(setPath); err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, "accepted set recovery unavailable"), nil
	}
	if err := p.crashPoint("before-set-reply"); err != nil {
		return setOutcome(api.AcceptanceOutcomeUnknown, "acceptance reply unavailable"), nil
	}
	return out, nil
}

func (p *Provider) publishSet(setPath string) error {
	defer p.releaseSet(setPath)
	defer p.advanceInventory()
	return cas.Change(setPath, func(cur []byte) ([]byte, error) {
		var sj setJournal
		if cur == nil || strict(cur, &sj) != nil {
			return nil, errors.New("acceptance: set journal unavailable")
		}
		if sj.Phase == "published" {
			return cur, nil
		}
		sj.Phase = "published"
		return json.Marshal(sj)
	})
}

// recoverSets runs at start, before journals are scanned: a prepared set's
// missing member journals and group record are written, and the scan that
// follows materializes them.
func (p *Provider) recoverSets() ([]string, error) {
	entries, err := os.ReadDir(p.setsDir())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var prepared []string
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(p.setsDir(), entry.Name())
		if err := regularFile(path); err != nil {
			return nil, err
		}
		raw, err := cas.Read(path)
		if err != nil {
			return nil, err
		}
		var sj setJournal
		if raw == nil || strict(raw, &sj) != nil {
			// One unreadable set costs only its own members; the provider
			// moves it aside and starts with the rest.
			p.reportError(fmt.Errorf("acceptance: set journal %s unreadable; moved aside", entry.Name()))
			if err := os.Rename(path, path+".unreadable"); err != nil {
				return nil, err
			}
			continue
		}
		if sj.Phase != "prepared" {
			continue
		}
		if err := p.writeSetMembers(entry.Name(), &sj); err != nil {
			p.reportError(fmt.Errorf("acceptance: set %s abandoned: %w", entry.Name(), err))
			if err := p.abandonSet(path, &sj); err != nil {
				return nil, err
			}
			continue
		}
		prepared = append(prepared, path)
	}
	return prepared, nil
}

// abandonSet ends a set whose members could not all be written: its group
// fails, and a replay of the set is a key conflict.
func (p *Provider) abandonSet(path string, sj *setJournal) error {
	if sj.Group != "" && validOperationID(sj.Group) {
		if _, err := p.changeGroup(sj.Group, func(g *groupRecord) error {
			if g.State == groupOpen || g.State == groupCommitting {
				g.State, g.Cause = groupFailed, "set"
			}
			return nil
		}); err != nil && !errors.Is(err, os.ErrNotExist) {
			p.reportError(fmt.Errorf("acceptance: group %s: %w", sj.Group, err))
		}
	}
	defer p.releaseSet(path)
	return cas.Change(path, func(cur []byte) ([]byte, error) {
		var current setJournal
		if cur == nil || strict(cur, &current) != nil {
			return cur, nil
		}
		current.Phase = setAbandoned
		return json.Marshal(current)
	})
}

// holdSet records which member journals a prepared set still has to write.
// A Submit of one of those identities completes the set first, so no member
// is ever admitted outside it [JOB-Y2].
func (p *Provider) holdSet(setPath string, sj *setJournal) {
	p.subjectsMu.Lock()
	defer p.subjectsMu.Unlock()
	if p.pendingSets == nil {
		p.pendingSets = map[string]string{}
	}
	for _, e := range sj.Members {
		p.pendingSets[filepath.Join(p.requests(), e.Name)] = setPath
	}
}

func (p *Provider) releaseSet(setPath string) {
	p.subjectsMu.Lock()
	defer p.subjectsMu.Unlock()
	for member, set := range p.pendingSets {
		if set == setPath {
			delete(p.pendingSets, member)
		}
	}
}

// completePendingSet writes and materializes the members of a prepared set
// that holds this journal path, if one does. It reports whether the path
// belongs to a set, and the error that left a prepared set uncompleted.
func (p *Provider) completePendingSet(memberPath string) (bool, error) {
	p.subjectsMu.RLock()
	setPath := p.pendingSets[memberPath]
	p.subjectsMu.RUnlock()
	if setPath == "" {
		return false, nil
	}
	raw, err := cas.Read(setPath)
	var sj setJournal
	if err != nil || raw == nil || strict(raw, &sj) != nil || sj.Phase != "prepared" {
		p.releaseSet(setPath)
		return true, nil
	}
	unlock, err := p.lockAdmission()
	if err != nil {
		return true, fmt.Errorf("acceptance: completing set %s: admission lock: %w", filepath.Base(setPath), err)
	}
	err = p.writeSetMembers(filepath.Base(setPath), &sj)
	unlock()
	if err != nil {
		p.reportError(fmt.Errorf("acceptance: set %s abandoned: %w", filepath.Base(setPath), err))
		//unchecked: a failed abandon leaves the set prepared, and the next start decides it again
		_ = p.abandonSet(setPath, &sj)
		return true, nil
	}
	for _, e := range sj.Members {
		path := filepath.Join(p.requests(), e.Name)
		if j, err := p.decodeJournal(e.Journal); err == nil {
			//unchecked: a member that cannot be indexed or materialized answers unknown to its own observer
			_ = p.indexJournal(path, j)
			_ = p.materialize(path)
		}
	}
	//unchecked: an unpublished set is completed again on the next start
	_ = p.publishSet(setPath)
	return true, nil
}

// validateRelations checks a journal's relation fields.
func (p *Provider) validateRelations(j *journal) error {
	if j.Parent == "" && len(j.After) == 0 && j.AfterOn == "" && j.Group == "" && j.Set == "" {
		return nil
	}
	if _, marked := p.features.Load(StorageFeatureSets); !marked && !slices.Contains(p.config.Features, StorageFeatureSets) {
		return errors.New("acceptance: set storage feature missing")
	}
	if j.Parent != "" && (!validOperationID(j.Parent) || j.Receipt != nil && j.Parent == j.Receipt.OperationID) {
		return errors.New("acceptance: invalid parent")
	}
	if j.Group != "" && !validOperationID(j.Group) {
		return errors.New("acceptance: invalid group")
	}
	if len(j.After) > 0 || j.AfterOn != "" {
		if err := (job.Dependencies{After: j.After, On: j.AfterOn}).Validate(); err != nil || len(j.After) == 0 {
			return err
		}
	}
	if j.Set != "" && (j.Set != filepath.Base(j.Set) || !strings.HasSuffix(j.Set, ".json")) {
		return errors.New("acceptance: invalid set name")
	}
	return nil
}

// applyRelations writes a journal's relations into its operation record.
func applyRelations(r *job.Record, j *journal) error {
	if j.Parent != "" {
		if err := r.SetParent(j.Parent); err != nil {
			return err
		}
	}
	if len(j.After) > 0 {
		if err := r.SetDependencies(job.Dependencies{After: j.After, On: j.AfterOn}); err != nil {
			return err
		}
	}
	if j.Group != "" {
		if err := r.SetGroup(j.Group); err != nil {
			return err
		}
	}
	return nil
}

func relationsMatch(j *journal, r *job.Record) bool {
	if r.ParentID() != j.Parent || r.GroupID() != j.Group {
		return false
	}
	d := r.Dependencies()
	if len(j.After) == 0 {
		return d == nil
	}
	on := j.AfterOn
	if on == "" {
		on = job.AfterComplete
	}
	return d != nil && slices.Equal(d.After, j.After) && d.On == on
}

func (p *Provider) readGroup(id string) (*groupRecord, error) {
	if !validOperationID(id) {
		return nil, errors.New("acceptance: invalid group id")
	}
	path := p.groupPath(id)
	if err := regularFile(path); err != nil {
		return nil, err
	}
	raw, err := cas.Read(path)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, os.ErrNotExist
	}
	var g groupRecord
	if err := strict(raw, &g); err != nil || g.ID != id {
		return nil, errors.New("acceptance: unreadable group record")
	}
	return &g, nil
}

func (p *Provider) changeGroup(id string, edit func(*groupRecord) error) (*groupRecord, error) {
	path := p.groupPath(id)
	if err := regularFile(path); err != nil {
		return nil, err
	}
	var out groupRecord
	err := cas.Change(path, func(cur []byte) ([]byte, error) {
		var g groupRecord
		if cur == nil || strict(cur, &g) != nil || g.ID != id {
			return nil, errors.New("acceptance: unreadable group record")
		}
		if err := edit(&g); err != nil {
			return nil, err
		}
		out = g
		return json.Marshal(g)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// view is the record as observation, results and dependency checks see it
// [JOB-Y5]. A group member's output stays staged until its group commits: a
// complete member reads running, waiting on its group. A member of a failed
// group reads failed with cause dependency. The stored record is unchanged.
func (p *Provider) view(r *job.Record) *job.Record {
	gid := r.GroupID()
	state := groupCommitted
	if gid != "" {
		state = groupOpen
		if g, err := p.readGroup(gid); err == nil {
			state = g.State
		}
	}
	waiting := ""
	switch {
	case state == groupFailed && r.State != job.StateFailed && r.State != job.StateCancelled:
		c := *r
		c.State, c.Error = job.StateFailed, job.DependencyErrorPrefix+"group"
		return &c
	case state != groupCommitted && r.State == job.StateComplete:
		c := *r
		c.State = job.StateRunning
		r, waiting = &c, "group:staged"
	case !r.State.Terminal() && r.Dependencies() != nil:
		if ready, _ := p.dependenciesReady(r); !ready {
			waiting = "dependency"
		}
	}
	if waiting == "" {
		return r
	}
	if r.Extensions != nil {
		c := *r
		c.Extensions = make(map[string]json.RawMessage, len(r.Extensions)+1)
		for k, v := range r.Extensions {
			c.Extensions[k] = v
		}
		r = &c
	} else {
		c := *r
		r = &c
		r.Extensions = map[string]json.RawMessage{}
	}
	r.Extensions[viewWaiting] = json.RawMessage(strconv.Quote(waiting))
	return r
}

// cancelStagedMember cancels the group of op when op is a complete member of
// a group that is still open: such a member reads running (JOB-Y5), and
// cancelling it cancels its group (JOB-Y9). The group moves open to failed
// in one change, so a group that began committing commits, and the cancel is
// then too late. It reports whether it failed the group.
func (p *Provider) cancelStagedMember(op string) bool {
	r, err := p.loadOperationRecord(op)
	if err != nil || r.State != job.StateComplete || r.GroupID() == "" {
		return false
	}
	failed := false
	if _, err := p.changeGroup(r.GroupID(), func(g *groupRecord) error {
		if g.State == groupOpen && slices.Contains(g.Members, op) {
			g.State, g.Cause, failed = groupFailed, op, true
		}
		return nil
	}); err != nil {
		return false
	}
	return failed
}

// viewedWaiting is the waiting word a view set, or "".
func viewedWaiting(r *job.Record) string {
	raw, ok := r.Extensions[viewWaiting]
	if !ok {
		return ""
	}
	word, err := strconv.Unquote(string(raw))
	if err != nil {
		return ""
	}
	return word
}

// dependencyFailure is the snapshot failure of a record the provider failed
// for a dependency or its group, or nil.
func dependencyFailure(r *job.Record) *api.WorkFailure {
	which, ok := strings.CutPrefix(r.Error, job.DependencyErrorPrefix)
	if r.State != job.StateFailed || !ok {
		return nil
	}
	message := "a job it depends on did not complete"
	if which == "group" {
		message = "another member of its group did not complete"
	}
	return &api.WorkFailure{Classification: api.FailureClassPermanent, Message: message, Cause: api.FailureCauseDependency}
}

// dependenciesReady reports whether a record's dependencies let it start,
// and the dependency that ended it, if one did [JOB-Y3]. An unknown or
// unreadable dependency holds the record.
func (p *Provider) dependenciesReady(r *job.Record) (ready bool, broken string) {
	d := r.Dependencies()
	if d == nil {
		return true, ""
	}
	ready = true
	for _, id := range d.After {
		dep, err := p.loadOperationRecord(id)
		if errors.Is(err, job.ErrNotFound) {
			p.subjectsMu.RLock()
			_, admitted := p.subjects[id]
			p.subjectsMu.RUnlock()
			if !admitted {
				// Retention removed it: it will never end as required.
				return false, id
			}
		}
		if err != nil {
			ready = false
			continue
		}
		dep = p.view(dep)
		switch {
		case dep.State == job.StateComplete:
		case dep.State.Terminal() && d.Terminal():
		case dep.State.Terminal():
			return false, id
		default:
			ready = false
		}
	}
	return ready, ""
}

// treeStore is the executor's store: work whose dependencies are not met is
// neither offered nor claimable [JOB-Y3], and neither is work the start held
// because no readable journal names it.
type treeStore struct {
	job.Store
	p *Provider
}

func (s treeStore) Root() string              { return s.p.store.Root() }
func (s treeStore) WorkPath(id string) string { return s.p.store.WorkPath(id) }
func (s treeStore) Subscribe(kind string) (job.Subscription, error) {
	if w, ok := s.Store.(job.Watchable); ok {
		return w.Subscribe(kind)
	}
	return nil, errors.New("acceptance: store has no subscription")
}

func (s treeStore) Orphans() ([]*job.Record, error) {
	all, err := s.Store.Orphans()
	out := all[:0:0]
	for _, r := range all {
		if ready, _ := s.p.dependenciesReady(r); ready && !s.p.journalHeld(r.ID) {
			out = append(out, r)
		}
	}
	return out, err
}

func (s treeStore) Claim(id, owner string, ttl time.Duration) (*job.Record, error) {
	if s.p.journalHeld(id) {
		return nil, fmt.Errorf("%w: %s has no readable journal", errStandingUnavailable, id)
	}
	r, err := s.p.store.Load(id)
	if err != nil {
		return nil, err
	}
	if ready, _ := s.p.dependenciesReady(r); !ready {
		return nil, fmt.Errorf("%w: %s waits for its dependencies", job.ErrLeaseHeld, id)
	}
	return s.Store.Claim(id, owner, ttl)
}

func (s treeStore) WatchChanges() *job.StoreChanges { return s.p.store.WatchChanges() }

// Update tells the provider's ended function when the update ends the
// operation.
func (s treeStore) Update(id string, epoch int64, mutate func(*job.Record) error) (*job.Record, error) {
	r, err := s.Store.Update(id, epoch, mutate)
	if err == nil && r != nil && r.State.Terminal() {
		s.p.notifyEnded()
	}
	return r, err
}

// SetOnEnded gives the provider a function told each time its executor
// ends an operation. It runs on the executor's call and must return at
// once; nil tells nobody.
func (p *Provider) SetOnEnded(ended func()) {
	if ended == nil {
		p.ended.Store(nil)
		return
	}
	p.ended.Store(&ended)
}

func (p *Provider) notifyEnded() {
	if ended := p.ended.Load(); ended != nil {
		(*ended)()
	}
}

// treeWakeup is the signal a new relation sends the tree clock.
func (p *Provider) treeWakeup() chan struct{} {
	p.treeWakeOnce.Do(func() { p.treeWake = make(chan struct{}, 1) })
	return p.treeWake
}

func (p *Provider) wakeTree() {
	select {
	case p.treeWakeup() <- struct{}{}:
	default:
	}
}

// treeClock drives groups, dependency failures and cascaded cancels while the
// executor runs [JOB-Y3, JOB-Y5, JOB-Y9]. A pass runs on each of the store's
// change events, on a new relation, and at the next lease expiry a pass had
// to wait for.
func (p *Provider) treeClock(ctx context.Context) {
	changes := p.store.WatchChanges()
	defer changes.Close()
	wake := p.treeWakeup()
	var due *time.Timer
	defer func() {
		if due != nil {
			due.Stop()
		}
	}()
	for {
		var next time.Time
		if p.treeActive.Load() {
			next = p.treePass(ctx)
		}
		var dueC <-chan time.Time
		if due != nil {
			due.Stop()
			due = nil
		}
		if !next.IsZero() {
			due = time.NewTimer(time.Until(next))
			dueC = due.C
		}
		select {
		case <-ctx.Done():
			return
		case _, open := <-changes.Changes():
			if !open {
				return
			}
		case <-wake:
			// A pass that found nothing to do may have slept the clock
			// after this relation arrived.
			p.treeActive.Store(true)
		case <-dueC:
		}
	}
}

// treePass advances the tree once and returns the next lease expiry it waits
// for, or the zero time.
func (p *Provider) treePass(ctx context.Context) time.Time {
	changed := false
	entries, err := os.ReadDir(p.groupsDir())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		p.reportError(fmt.Errorf("acceptance groups: %w", err))
	}
	for _, entry := range entries {
		id, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok {
			continue
		}
		moved, err := p.driveGroup(ctx, id)
		if err != nil {
			p.reportError(fmt.Errorf("acceptance group %s: %w", id, err))
		}
		changed = changed || moved
	}
	records, _ := p.store.List()
	byID := make(map[string]*job.Record, len(records))
	for _, r := range records {
		byID[r.ID] = r
	}
	now := time.Now()
	active := false
	var next time.Time
	for _, r := range records {
		if r.State.Terminal() {
			continue
		}
		if r.ParentID() != "" || r.Dependencies() != nil || r.GroupID() != "" {
			active = true
		}
		if parent := byID[r.ParentID()]; parent != nil && (parent.State == job.StateCancelled || parent.Intent != nil && parent.Intent.Want == job.WantCancel) && (r.Intent == nil || r.Intent.Want != job.WantCancel) {
			if _, err := p.store.SetIntent(r.ID, job.WantCancel, treeIntentBy); err == nil {
				changed = true
			}
			continue
		}
		if r.Dependencies() == nil || r.State != job.StatePending {
			continue
		}
		if r.Lease.Held(now) {
			// A lease lapses without a write; the clock wakes for it.
			if until := r.Lease.ExpiresAt.Time; next.IsZero() || until.Before(next) {
				next = until
			}
			continue
		}
		if _, broken := p.dependenciesReady(r); broken != "" {
			if _, err := p.store.FailDependent(r.ID, broken); err == nil {
				changed = true
			}
		}
	}
	// The clock sleeps once no unfinished work names a relation; a new set
	// wakes it [JOB-Y5].
	if !active && !p.groupsOpen() {
		p.treeActive.Store(false)
	}
	if changed {
		_, gate := p.workObservationSource()
		gate.Advance()
	}
	return next
}

// driveGroup moves one group one step at a time: open to committing once
// every member is complete, committing to committed once every member's
// publication is recorded, and open to failed once any member failed or was
// cancelled [JOB-Y5].
func (p *Provider) driveGroup(ctx context.Context, id string) (bool, error) {
	g, err := p.readGroup(id)
	if err != nil {
		return false, err
	}
	if g.State == groupCommitted {
		return false, nil
	}
	members := make([]*job.Record, 0, len(g.Members))
	for _, op := range g.Members {
		r, err := p.loadOperationRecord(op)
		if errors.Is(err, job.ErrNotFound) {
			// The set is still materializing its members.
			return false, nil
		}
		if err != nil {
			return false, err
		}
		members = append(members, r)
	}
	changed := false
	if g.State == groupOpen {
		complete, ended, cancelling := 0, "", false
		for _, r := range members {
			switch {
			case r.State == job.StateComplete:
				complete++
			case r.State == job.StateFailed || r.State == job.StateCancelled:
				if ended == "" {
					ended = r.ID
				}
			case r.Intent != nil && r.Intent.Want == job.WantCancel:
				cancelling = true
			}
		}
		switch {
		case ended != "":
			if g, err = p.changeGroup(id, func(g *groupRecord) error {
				if g.State == groupOpen {
					g.State, g.Cause = groupFailed, ended
				}
				return nil
			}); err != nil {
				return false, err
			}
			changed = true
		case cancelling:
			// Cancelling a member cancels the group [JOB-Y9].
			for _, r := range members {
				if !r.State.Terminal() && (r.Intent == nil || r.Intent.Want != job.WantCancel) {
					if _, err := p.store.SetIntent(r.ID, job.WantCancel, treeIntentBy); err == nil {
						changed = true
					}
				}
			}
			return changed, nil
		case complete == len(members):
			if g, err = p.changeGroup(id, func(g *groupRecord) error {
				if g.State == groupOpen {
					g.State = groupCommitting
				}
				return nil
			}); err != nil {
				return false, err
			}
			changed = true
		default:
			return false, nil
		}
	}
	if g.State == groupFailed {
		for _, r := range members {
			if !r.State.Terminal() && (r.Intent == nil || r.Intent.Want != job.WantCancel) {
				if _, err := p.store.SetIntent(r.ID, job.WantCancel, treeIntentBy); err == nil {
					changed = true
				}
			}
		}
		return changed, nil
	}
	if g.State != groupCommitting {
		return changed, nil
	}
	publisher, _ := p.executor.(GroupPublisher)
	for _, r := range members {
		if slices.Contains(g.Published, r.ID) {
			continue
		}
		if publisher != nil {
			if err := publisher.PublishMember(ctx, r); err != nil {
				return changed, err
			}
		}
		if err := p.crashPoint("group-publish"); err != nil {
			return changed, err
		}
		if g, err = p.changeGroup(id, func(g *groupRecord) error {
			if !slices.Contains(g.Published, r.ID) {
				g.Published = append(g.Published, r.ID)
			}
			return nil
		}); err != nil {
			return changed, err
		}
		changed = true
	}
	if _, err := p.changeGroup(id, func(g *groupRecord) error {
		if g.State == groupCommitting && len(g.Published) == len(g.Members) {
			g.State = groupCommitted
		}
		return nil
	}); err != nil {
		return changed, err
	}
	return true, nil
}

// cascadeCancel records cancel intent on every non-terminal descendant of
// op, deepest first, and on every member of each group it reaches
// [JOB-Y9]. A cancel right on op covers them all. It returns every
// descendant or group it could not read or cancel; a member that ended or
// was removed meanwhile is the outcome wanted.
func (p *Provider) cascadeCancel(op, by string) error {
	visited := map[string]bool{}
	var order []*job.Record
	var errs []error
	var walk func(string)
	walk = func(id string) {
		if visited[id] || len(visited) >= 4*MaxTreeNodes {
			return
		}
		visited[id] = true
		r, err := p.loadOperationRecord(id)
		if errors.Is(err, job.ErrNotFound) {
			return
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("acceptance: cancel of %s: reading %s: %w", op, id, err))
			return
		}
		p.subjectsMu.RLock()
		children := slices.Clone(p.children[id])
		p.subjectsMu.RUnlock()
		for _, c := range children {
			walk(c)
		}
		if gid := r.GroupID(); gid != "" {
			g, err := p.readGroup(gid)
			if err != nil {
				errs = append(errs, fmt.Errorf("acceptance: cancel of %s: reading group %s: %w", op, gid, err))
			} else {
				for _, m := range g.Members {
					walk(m)
				}
			}
		}
		order = append(order, r)
	}
	walk(op)
	for _, r := range order {
		if r.ID == op || r.State.Terminal() {
			continue
		}
		if _, err := p.store.SetIntent(r.ID, job.WantCancel, by); err != nil && !errors.Is(err, job.ErrTerminal) && !errors.Is(err, job.ErrNotFound) {
			errs = append(errs, fmt.Errorf("acceptance: cancel of %s: member %s: %w", op, r.ID, err))
		}
	}
	return errors.Join(errs...)
}

// childrenOf lists the accepted operations naming op as their parent, owned
// by the same caller, sorted by operation id.
func (b *bound) childrenOf(op string) []string {
	p := b.provider
	p.subjectsMu.RLock()
	ids := slices.Clone(p.children[op])
	p.subjectsMu.RUnlock()
	sort.Strings(ids)
	return ids
}

// groupsOpen reports whether any group is still open or committing.
func (p *Provider) groupsOpen() bool {
	entries, err := os.ReadDir(p.groupsDir())
	if err != nil {
		return false
	}
	for _, entry := range entries {
		id, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok {
			continue
		}
		if g, err := p.readGroup(id); err != nil || g.State == groupOpen || g.State == groupCommitting {
			return true
		}
	}
	return false
}

// ownedOperation returns the journal and viewed record of an operation the
// caller owns, or ok false.
func (b *bound) ownedOperation(op string) (*journal, *job.Record, bool) {
	p := b.provider
	p.subjectsMu.RLock()
	s, found := p.subjects[op]
	p.subjectsMu.RUnlock()
	if !found {
		return nil, nil, false
	}
	j, err := p.indexedJournal(op, s)
	if err != nil || !b.ownsJournal(j) || j.Phase != "published" {
		return nil, nil, false
	}
	r, err := p.loadOperationRecord(op)
	if err != nil || validateOperationRecord(j, r) != nil {
		return nil, nil, false
	}
	return j, p.view(r), true
}

func (b *bound) Children(parent api.RequestIdentity, cursor string) (api.InventoryPage, error) {
	refusal := func(word api.InventoryOutcome) (api.InventoryPage, error) {
		return api.InventoryPage{Outcome: word, Snapshots: []api.OperationSnapshot{}}, nil
	}
	if len(cursor) > 256 || cursor != "" && !validOperationID(cursor) {
		return refusal(api.InventoryOutcomeInvalid)
	}
	accepted, _, outcome := b.operation(parent)
	switch outcome {
	case api.ObservationOutcomeObserved:
	case api.ObservationOutcomeForbidden:
		return refusal(api.InventoryOutcomeForbidden)
	case api.ObservationOutcomeInvalid:
		return refusal(api.InventoryOutcomeInvalid)
	default:
		return refusal(api.InventoryOutcomeUnavailable)
	}
	page := api.InventoryPage{Outcome: api.InventoryOutcomePage, Snapshots: []api.OperationSnapshot{}, Complete: true}
	for _, id := range b.childrenOf(accepted.Receipt.OperationID) {
		if id <= cursor {
			continue
		}
		j, r, ok := b.ownedOperation(id)
		if !ok {
			continue
		}
		if len(page.Snapshots) == childrenPage {
			page.Complete = false
			page.Next = page.Snapshots[len(page.Snapshots)-1].Receipt.OperationID
			break
		}
		page.Snapshots = append(page.Snapshots, *operationSnapshot(j, r, b.provider.executor, j.ResultLost))
	}
	return page, nil
}

func (b *bound) Tree(id api.RequestIdentity) (api.WorkTree, error) {
	accepted, record, outcome := b.operation(id)
	if outcome != api.ObservationOutcomeObserved {
		return api.WorkTree{Outcome: outcome, Nodes: []api.TreeNode{}}, nil
	}
	tree := api.WorkTree{Outcome: api.ObservationOutcomeObserved, Nodes: []api.TreeNode{}, Complete: true}
	type item struct {
		j      *journal
		r      *job.Record
		parent string
		depth  int64
	}
	var walk func(item)
	visited := map[string]bool{}
	walk = func(it item) {
		if visited[it.r.ID] {
			return
		}
		if len(tree.Nodes) == MaxTreeNodes {
			tree.Complete = false
			return
		}
		visited[it.r.ID] = true
		tree.Nodes = append(tree.Nodes, api.TreeNode{Snapshot: *operationSnapshot(it.j, it.r, b.provider.executor, it.j.ResultLost), Parent: it.parent, Group: it.r.GroupID(), Depth: it.depth})
		for _, child := range b.childrenOf(it.r.ID) {
			if len(tree.Nodes) >= MaxTreeNodes {
				tree.Complete = false
				return
			}
			j, r, ok := b.ownedOperation(child)
			if ok {
				walk(item{j: j, r: r, parent: it.r.ID, depth: it.depth + 1})
			}
		}
	}
	walk(item{j: accepted, r: record, parent: record.ParentID()})
	tree.Progress = rollUp(tree.Nodes)
	return tree, nil
}

// rollUp weighs nodes by their known totals, or else counts complete nodes
// against all nodes [JOB-Y7].
func rollUp(nodes []api.TreeNode) api.WorkProgress {
	var done, total, complete int64
	known := true
	for _, n := range nodes {
		if n.Snapshot.Progress.Total <= 0 {
			known = false
		}
		done += min(n.Snapshot.Progress.Done, max(n.Snapshot.Progress.Total, 0))
		total += n.Snapshot.Progress.Total
		if n.Snapshot.State == api.WorkStateComplete {
			complete++
		}
	}
	if known && total > 0 {
		return api.WorkProgress{Done: done, Total: total}
	}
	return api.WorkProgress{Done: complete, Total: int64(len(nodes))}
}

// subtreeStamp extends a record's JOB-N1 stamp with its descendants' and
// lists their kinds, so following a parent follows its subtree [JOB-Y6].
func (b *bound) subtreeStamp(r *job.Record) (string, []string) {
	kinds := []string{r.Kind}
	children := b.childrenOf(r.ID)
	if len(children) == 0 && r.GroupID() == "" {
		return workStamp(r), kinds
	}
	h := sha256.New()
	h.Write([]byte(workStamp(r)))
	visited := map[string]bool{r.ID: true}
	queue := children
	for len(queue) > 0 && len(visited) < MaxTreeNodes && len(queue) < 4*MaxTreeNodes {
		id := queue[0]
		queue = queue[1:]
		if visited[id] {
			continue
		}
		visited[id] = true
		_, c, ok := b.ownedOperation(id)
		if !ok {
			continue
		}
		h.Write([]byte(workStamp(c)))
		if !slices.Contains(kinds, c.Kind) {
			kinds = append(kinds, c.Kind)
		}
		queue = append(queue, b.childrenOf(id)...)
	}
	return hex.EncodeToString(h.Sum(nil)), kinds
}
