package acceptanceprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// setExecutor refuses a submission whose spec asks to be refused, so one
// member of a set can fail preparation.
type setExecutor struct{}

func (setExecutor) Profile() string { return "set-test-v1" }
func (setExecutor) Prepare(id, kind string, spec []byte) ([]byte, error) {
	if bytes.Contains(spec, []byte("refuse")) {
		return nil, errors.New("refused")
	}
	return json.Marshal(map[string]string{"work": id, "spec": string(spec)})
}
func (setExecutor) Serve(context.Context, job.Store) error { return nil }

func openSetProvider(t *testing.T) (*Provider, string) {
	t.Helper()
	root := t.TempDir()
	p, err := OpenWithExecutor(root, "logical-owner", setExecutor{})
	if err != nil {
		t.Fatal(err)
	}
	return p, root
}

func member(p *Provider, key, spec string) api.SetMember {
	s := submission(p, key)
	s.Spec = []byte(spec)
	return api.SetMember{Submission: s}
}

func submitSet(t *testing.T, c api.RecoverableAcceptance, set api.JobSet) api.SetAcceptance {
	t.Helper()
	v, err := c.SubmitSet(set)
	if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted || len(v.Receipts) != len(set.Members) {
		t.Fatalf("submit set: %+v %v", v, err)
	}
	return v
}

func TestOfferDownloadLookupUsesItsOwnCallerKeyAndSetJournal(t *testing.T) {
	p, root := openSetProvider(t)
	caller, foreign := canonicalVersions(t)
	foreignSubject := *foreign.Subject
	foreignSubject.Program += "-other"
	foreign.Subject = &foreignSubject
	enableCanonical(t, p)
	b := p.BindBinding(caller).(*bound)
	const key = "chosen-model"
	ordinary := submitSet(t, b, api.JobSet{Members: []api.SetMember{member(p, key, `{"ordinary":true}`)}})
	if got := b.lookupOfferDownload(key); got.Outcome != api.AcceptanceOutcomeInvalid || got.Reason != "offer_changed" || len(got.Receipts) != 0 {
		t.Fatalf("ordinary same-key set answered offer lookup: %+v", got)
	}
	files := []api.Submission{{Spec: []byte(`{"file":1}`)}, {Spec: []byte(`{"file":2}`)}}
	first := b.offerDownloadSet(key, files, func() error { return nil })
	if first.Outcome != api.AcceptanceOutcomeAccepted || len(first.Receipts) != 2 || first.Group == "" ||
		first.Receipts[0].OperationID == ordinary.Receipts[0].OperationID {
		t.Fatalf("offer set: %+v", first)
	}
	if got := b.lookupOfferDownload(key); !reflect.DeepEqual(got, first) {
		t.Fatalf("offer lookup: %+v want %+v", got, first)
	}
	if got := b.offerDownloadSet(key, files, func() error { return nil }); !reflect.DeepEqual(got, first) || jobs(t, root) != 3 {
		t.Fatalf("offer replay changed acceptance: %+v", got)
	}
	changed := slices.Clone(files)
	changed[1].Spec = []byte(`{"file":3}`)
	if got := b.offerDownloadSet(key, changed, func() error { return nil }); got.Outcome != api.AcceptanceOutcomeKeyConflict || len(got.Receipts) != 0 {
		t.Fatalf("changed offer replay: %+v", got)
	}
	if got := p.BindBinding(foreign).(*bound).lookupOfferDownload(key); got.Outcome != api.AcceptanceOutcomeInvalid || len(got.Receipts) != 0 {
		t.Fatalf("foreign offer lookup: %+v", got)
	}
	if got := p.Bind("").(*bound).lookupOfferDownload(key); got.Outcome != api.AcceptanceOutcomeForbidden || len(got.Receipts) != 0 {
		t.Fatalf("unbound offer lookup: %+v", got)
	}
	scope, err := canonicalSubjectScope(caller)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.offerDownloadSetPath(scope, key), []byte(`{"broken":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got := b.lookupOfferDownload(key); got.Outcome != api.AcceptanceOutcomeUnknown || len(got.Receipts) != 0 {
		t.Fatalf("unreadable offer was mistaken for a missing token: %+v", got)
	}
}

func TestAcceptedOfferRequestChecksTheDurableMember(t *testing.T) {
	p, _ := openSetProvider(t)
	caller, foreign := canonicalVersions(t)
	foreignSubject := *foreign.Subject
	foreignSubject.Program += "-other"
	foreign.Subject = &foreignSubject
	enableCanonical(t, p)
	const spec = `{"artifact":{"digest":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","size":8}}`
	b := p.BindBinding(caller).(*bound)
	ob := p.BindBinding(foreign).(*bound)
	check := func(op, want string) {
		t.Helper()
		got, found, err := p.AcceptedOfferRequest(t.Context(), op)
		if err != nil || found != (want != "") || string(got) != want {
			t.Fatalf("accepted offer for %q: found=%v body=%s err=%v", op, found, got, err)
		}
	}
	ordinaryMember := member(p, "ordinary", spec)
	ordinaryMember.Submission.Kind = offerDownloadKind
	ordinary := submitSet(t, ob, api.JobSet{Members: []api.SetMember{ordinaryMember}})
	check(ordinary.Receipts[0].OperationID, "")
	refused := b.offerDownloadSet("refused", []api.Submission{{Spec: []byte(spec)}, {Spec: []byte(`{"refuse":true}`)}}, func() error { return nil })
	if refused.Outcome != api.AcceptanceOutcomeInvalid || len(refused.Receipts) != 0 {
		t.Fatalf("refusal created a member: %+v", refused)
	}
	check(ordinary.Receipts[0].OperationID, "")
	const key = "chosen"
	offer := b.offerDownloadSet(key, []api.Submission{{Spec: []byte(spec)}, {Spec: []byte(`{"other":1}`)}}, func() error { return nil })
	if offer.Outcome != api.AcceptanceOutcomeAccepted || len(offer.Receipts) != 2 {
		t.Fatalf("offer set: %+v", offer)
	}
	check(ordinary.Receipts[0].OperationID, "")
	check(offer.Receipts[0].OperationID, spec)
	check(offer.Receipts[1].OperationID, `{"other":1}`)
	scope, err := canonicalSubjectScope(caller)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.offerDownloadSetPath(scope, key), []byte(`{"broken":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got, found, err := p.AcceptedOfferRequest(t.Context(), offer.Receipts[0].OperationID); err == nil || found || got != nil {
		t.Fatalf("unreadable set granted a keep: found=%v body=%s err=%v", found, got, err)
	}
}

func TestOfferDownloadRecoversAcceptedSetAfterLostReplyAndRestart(t *testing.T) {
	p, root := openSetProvider(t)
	caller, _ := canonicalVersions(t)
	enableCanonical(t, p)
	p.fault = func(point string) error {
		if point == "after-set-journal" {
			return errors.New("reply lost after durable acceptance")
		}
		return nil
	}
	b := p.BindBinding(caller).(*bound)
	const key = "restart-offer"
	files := []api.Submission{{Spec: []byte(`{"file":1}`)}, {Spec: []byte(`{"file":2}`)}}
	if got := b.offerDownloadSet(key, files, func() error { return nil }); got.Outcome != api.AcceptanceOutcomeUnknown || len(got.Receipts) != 0 || jobs(t, root) != 0 {
		t.Fatalf("lost reply should leave only the prepared WAL: %+v", got)
	}
	first := b.lookupOfferDownload(key)
	if first.Outcome != api.AcceptanceOutcomeAccepted || len(first.Receipts) != 2 || jobs(t, root) != 0 {
		t.Fatalf("prepared WAL lookup changed work or hid receipts: %+v", first)
	}
	if err := p.CloseInventory(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithExecutor(root, "logical-owner", setExecutor{})
	if err != nil {
		t.Fatal(err)
	}
	enableCanonical(t, reopened)
	got := reopened.BindBinding(caller).(*bound).lookupOfferDownload(key)
	if !reflect.DeepEqual(got, first) || jobs(t, root) != 2 {
		t.Fatalf("restart changed receipts or materialized extra jobs: %+v want %+v", got, first)
	}
	for i, receipt := range got.Receipts {
		spec, found, err := reopened.AcceptedOfferRequest(t.Context(), receipt.OperationID)
		if err != nil || !found || !bytes.Equal(spec, files[i].Spec) {
			t.Fatalf("offer member %d after restart: found=%v body=%s err=%v", i, found, spec, err)
		}
	}
}

func TestFramedOfferDownloadKeepsCallerAndKindPolicy(t *testing.T) {
	if err := identity.CanEver(listen.Program); err != nil {
		t.Skip(err)
	}
	p, root := openSetProvider(t)
	enableCanonical(t, p)
	authorize := func(peer *identity.Peer) (Binding, error) {
		user, err := peer.User.AtLeast(listen.Program.User)
		if err != nil {
			return Binding{}, err
		}
		path, err := peer.Path.AtLeast(listen.Program.Path)
		if err != nil {
			return Binding{}, err
		}
		account := user.SID
		if user.Kind == "posix" {
			account = fmt.Sprint(user.UID)
		}
		path = filepath.Clean(path)
		scope, err := LocalSubjectScope(user.Kind, account, path)
		return Binding{Scope: scope, Origin: "local", Subject: &AuthenticatedSubject{
			AccountKind: user.Kind, Account: account, Executable: path, Program: path,
		}}, err
	}
	files := []api.Submission{{Spec: []byte(`{"file":1}`)}}
	var accepted api.SetAcceptance
	for _, tc := range []struct {
		method string
		files  []api.Submission
		err    error
		want   api.AcceptanceOutcome
	}{
		{"Submit", files, errors.New("kind blocked"), api.AcceptanceOutcomeForbidden},
		{"Reconcile", nil, ErrPolicyUnavailable, api.AcceptanceOutcomeUnavailable},
		{"Submit", files, nil, api.AcceptanceOutcomeAccepted},
		{"Reconcile", nil, nil, api.AcceptanceOutcomeAccepted},
	} {
		var result api.SetAcceptance
		serverErr := localExchangeWith(t, func(ctx context.Context, conn listen.Conn) error {
			call, err := listen.ReceiveFramed(ctx, conn, listen.Program, MaxFrameBytes)
			if err != nil {
				return err
			}
			defer call.Close()
			policy := func(ctx context.Context, peer *identity.Peer, service, method string) error {
				kind, kinded := SubmitKind(ctx)
				if peer == nil || service != "abstraction.job/acceptance@1" || method != tc.method ||
					kinded != (method == "Submit") || kinded && kind != "download" {
					t.Errorf("unexpected native Job policy input: %q %q %q", service, method, kind)
				}
				return tc.err
			}
			result = p.OfferDownload(ctx, call, authorize, policy, "native-offer", tc.files)
			return nil
		}, false, func(client *api.RecoverableAcceptanceClient) { _, _ = client.GetHistoryWindow() })
		if serverErr != nil || result.Outcome != tc.want {
			t.Fatalf("%s: %+v %v", tc.method, result, serverErr)
		}
		if tc.method == "Submit" && tc.err == nil {
			accepted = result
		} else if tc.want == api.AcceptanceOutcomeAccepted && !reflect.DeepEqual(result, accepted) {
			t.Fatalf("native lookup lost accepted work: %+v want %+v", result, accepted)
		}
	}
	if jobs(t, root) != 1 {
		t.Fatal("denied or recovered calls created another job")
	}
}

func TestOfferDownloadRechecksBeforeTheNativeSetWrite(t *testing.T) {
	p, root := openSetProvider(t)
	caller, _ := canonicalVersions(t)
	enableCanonical(t, p)
	b := p.BindBinding(caller).(*bound)
	files := []api.Submission{{Spec: []byte(`{"file":1}`)}}
	checks := 0
	got := b.offerDownloadSet("ended-caller", files, func() error {
		checks++
		if checks == 1 {
			return nil
		}
		return context.Canceled
	})
	if got.Outcome != api.AcceptanceOutcomeUnknown || checks != 2 || jobs(t, root) != 0 {
		t.Fatalf("the late refusal should leave no work: %+v, %d checks", got, checks)
	}
	if got := b.lookupOfferDownload("ended-caller"); got.Outcome != api.AcceptanceOutcomeInvalid || got.Reason != "offer_changed" {
		t.Fatalf("the late refusal left acceptance evidence: %+v", got)
	}
}

// finish ends a record as its executor would.
func finish(t *testing.T, p *Provider, id string, state job.State) {
	t.Helper()
	held, err := p.store.Claim(id, "test-runner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.store.Update(id, held.Lease.Epoch, func(r *job.Record) error {
		r.State = state
		if state == job.StateFailed {
			r.Error = "transfer failed"
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func observe(t *testing.T, p *Provider, scope string, r api.Receipt) *api.OperationSnapshot {
	t.Helper()
	v, err := p.BindOperations(scope).ObserveWork(r.Identity)
	if err != nil || v.Outcome != api.ObservationOutcomeObserved {
		t.Fatalf("observe: %+v %v", v, err)
	}
	return v.Snapshot
}

// JOB-Y2: one refused member admits no member, and a replay of an accepted
// set returns its receipts.
func TestSubmitSetAdmitsEveryMemberOrNone(t *testing.T) {
	p, root := openSetProvider(t)
	alice := p.Bind("alice")
	refused, err := alice.SubmitSet(api.JobSet{Members: []api.SetMember{member(p, "a", `{"n":1}`), member(p, "b", `{"refuse":true}`), member(p, "c", `{"n":3}`)}, Group: true})
	if err != nil || refused.Outcome != api.AcceptanceOutcomeInvalid || len(refused.Receipts) != 0 {
		t.Fatalf("refused set: %+v %v", refused, err)
	}
	if jobs(t, root) != 0 {
		t.Fatal("a refused set admitted a member")
	}
	if v, _ := p.BindOperations("alice").ObserveWork(submission(p, "a").Identity); v.Outcome != api.ObservationOutcomeUnknown {
		t.Fatalf("a refused set left member evidence: %+v", v)
	}
	set := api.JobSet{Members: []api.SetMember{member(p, "a", `{"n":1}`), member(p, "b", `{"n":2}`), member(p, "c", `{"n":3}`)}, Group: true}
	first := submitSet(t, alice, set)
	if jobs(t, root) != 3 || first.Group == "" {
		t.Fatalf("set admitted %d jobs, group %q", jobs(t, root), first.Group)
	}
	again := submitSet(t, alice, set)
	for i := range first.Receipts {
		if again.Receipts[i].OperationID != first.Receipts[i].OperationID {
			t.Fatal("replay created other operations")
		}
	}
	if jobs(t, root) != 3 {
		t.Fatal("replay admitted more work")
	}
	changed := set
	changed.Members = slices.Clone(set.Members)
	changed.Members[1] = member(p, "b", `{"n":22}`)
	if v, _ := alice.SubmitSet(changed); v.Outcome != api.AcceptanceOutcomeKeyConflict {
		t.Fatalf("changed replay: %+v", v)
	}
	// Each member keeps its own identity.
	if v := accept(t, alice, set.Members[0].Submission); v.OperationID != first.Receipts[0].OperationID {
		t.Fatal("member identity lost its operation")
	}
	for _, r := range first.Receipts {
		rec, err := p.store.Load(r.OperationID)
		if err != nil || rec.GroupID() != first.Group || !slices.Contains(rec.Critical, job.FeatureGroup) {
			t.Fatalf("member record lacks its group: %+v %v", rec, err)
		}
	}
}

// JOB-Y3, JOB-Y8: cycles, unknown ids and another program's operations are
// refused at submit.
func TestSubmitSetRefusesCyclesUnknownAndForeignOperations(t *testing.T) {
	p, root := openSetProvider(t)
	alice := p.Bind("alice")
	a, b := member(p, "a", `{}`), member(p, "b", `{}`)
	a.After, b.After = []string{"member:2"}, []string{"member:1"}
	if v, _ := alice.SubmitSet(api.JobSet{Members: []api.SetMember{a, b}}); v.Outcome != api.AcceptanceOutcomeInvalid {
		t.Fatalf("cycle: %+v", v)
	}
	a, b = member(p, "a", `{}`), member(p, "b", `{}`)
	a.Parent, b.Parent = "member:2", "member:1"
	if v, _ := alice.SubmitSet(api.JobSet{Members: []api.SetMember{a, b}}); v.Outcome != api.AcceptanceOutcomeInvalid {
		t.Fatalf("parent cycle: %+v", v)
	}
	c := member(p, "c", `{}`)
	c.After = []string{"1700000000000-00000000000000000000"}
	if v, _ := alice.SubmitSet(api.JobSet{Members: []api.SetMember{c}}); v.Outcome != api.AcceptanceOutcomeForbidden {
		t.Fatalf("unknown id: %+v", v)
	}
	bobs := accept(t, p.Bind("bob"), submission(p, "bob-work"))
	child := member(p, "d", `{}`)
	child.Parent = bobs.OperationID
	if v, _ := alice.SubmitSet(api.JobSet{Members: []api.SetMember{child}}); v.Outcome != api.AcceptanceOutcomeForbidden {
		t.Fatalf("another program's parent: %+v", v)
	}
	dep := member(p, "e", `{}`)
	dep.After = []string{bobs.OperationID}
	if v, _ := alice.SubmitSet(api.JobSet{Members: []api.SetMember{dep}}); v.Outcome != api.AcceptanceOutcomeForbidden {
		t.Fatalf("another program's dependency: %+v", v)
	}
	if jobs(t, root) != 1 {
		t.Fatal("a refused set admitted work")
	}
}

// JOB-Y5: a group's members stay staged until every member is complete, and
// then commit once.
func TestGroupStagesUntilEveryMemberCompletesThenCommitsOnce(t *testing.T) {
	p, _ := openSetProvider(t)
	alice := p.Bind("alice")
	set := api.JobSet{Group: true}
	for _, key := range []string{"w1", "w2", "w3", "w4"} {
		set.Members = append(set.Members, member(p, key, `{"file":"`+key+`"}`))
	}
	v := submitSet(t, alice, set)
	for _, r := range v.Receipts[:3] {
		finish(t, p, r.OperationID, job.StateComplete)
	}
	p.treePass(context.Background())
	for _, r := range v.Receipts[:3] {
		s := observe(t, p, "alice", r)
		if s.State != api.WorkStateRunning || s.Waiting != "group:staged" {
			t.Fatalf("a staged member is visible: %+v", s)
		}
	}
	page, _ := p.BindInventory("alice").ListWork("", 64)
	for _, s := range page.Snapshots {
		if s.State == api.WorkStateComplete {
			t.Fatal("the listing shows a partial set")
		}
	}
	finish(t, p, v.Receipts[3].OperationID, job.StateComplete)
	p.treePass(context.Background())
	p.treePass(context.Background())
	g, err := p.readGroup(v.Group)
	if err != nil || g.State != groupCommitted || len(g.Published) != 4 {
		t.Fatalf("group: %+v %v", g, err)
	}
	for _, r := range v.Receipts {
		if s := observe(t, p, "alice", r); s.State != api.WorkStateComplete {
			t.Fatalf("committed member: %+v", s)
		}
	}
	before, _ := json.Marshal(g)
	p.treePass(context.Background())
	after, _ := p.readGroup(v.Group)
	if raw, _ := json.Marshal(after); !bytes.Equal(raw, before) {
		t.Fatal("a committed group moved again")
	}
}

// JOB-Y5, JOB-Y9: one failed member fails the group, hides the others'
// outputs and cancels the rest.
func TestGroupFailsTogether(t *testing.T) {
	p, _ := openSetProvider(t)
	alice := p.Bind("alice")
	set := api.JobSet{Group: true, Members: []api.SetMember{member(p, "x1", `{}`), member(p, "x2", `{}`), member(p, "x3", `{}`)}}
	v := submitSet(t, alice, set)
	finish(t, p, v.Receipts[0].OperationID, job.StateComplete)
	finish(t, p, v.Receipts[1].OperationID, job.StateFailed)
	p.treePass(context.Background())
	if g, _ := p.readGroup(v.Group); g.State != groupFailed {
		t.Fatalf("group state %q", g.State)
	}
	s := observe(t, p, "alice", v.Receipts[0])
	if s.State != api.WorkStateFailed || s.Failure == nil || s.Failure.Cause != api.FailureCauseDependency {
		t.Fatalf("a failed group's complete member: %+v", s)
	}
	if s := observe(t, p, "alice", v.Receipts[2]); !s.CancellationRequested {
		t.Fatal("a failed group left a member running")
	}
	// Cancelling one member of another group cancels the group.
	other := submitSet(t, alice, api.JobSet{Group: true, Members: []api.SetMember{member(p, "y1", `{}`), member(p, "y2", `{}`)}})
	if c, _ := alice.CancelWork(other.Receipts[0].Identity); c.Outcome != api.CancellationOutcomeRequested {
		t.Fatalf("cancel: %+v", c)
	}
	if s := observe(t, p, "alice", other.Receipts[1]); !s.CancellationRequested {
		t.Fatal("cancelling a member left its group running")
	}
	// A complete member staged in its open group reads running, so its
	// cancellation is requested and fails the group (JOB-Y5, JOB-Y9).
	staged := submitSet(t, alice, api.JobSet{Group: true, Members: []api.SetMember{member(p, "z1", `{}`), member(p, "z2", `{}`)}})
	finish(t, p, staged.Receipts[0].OperationID, job.StateComplete)
	if s := observe(t, p, "alice", staged.Receipts[0]); s.State != api.WorkStateRunning || s.Waiting != "group:staged" {
		t.Fatalf("a staged member: %+v", s)
	}
	if c, _ := alice.CancelWork(staged.Receipts[0].Identity); c.Outcome != api.CancellationOutcomeRequested {
		t.Fatalf("cancel of a staged member: %+v", c)
	}
	if g, _ := p.readGroup(staged.Group); g.State != groupFailed {
		t.Fatalf("a staged member's cancel left its group %q", g.State)
	}
	if s := observe(t, p, "alice", staged.Receipts[1]); !s.CancellationRequested {
		t.Fatal("cancelling a staged member left its group running")
	}
	// Every member complete and the group not yet committing: the cancel
	// still wins, and the group never commits.
	done := submitSet(t, alice, api.JobSet{Group: true, Members: []api.SetMember{member(p, "v1", `{}`), member(p, "v2", `{}`)}})
	finish(t, p, done.Receipts[0].OperationID, job.StateComplete)
	finish(t, p, done.Receipts[1].OperationID, job.StateComplete)
	if c := alice.(*bound).cancelOperation(done.Receipts[1].OperationID); c.Outcome != api.OperatorCancellationOutcomeRequested {
		t.Fatalf("operator cancel of a staged member: %+v", c)
	}
	p.treePass(context.Background())
	if g, _ := p.readGroup(done.Group); g.State != groupFailed {
		t.Fatalf("a group cancelled before its commit is %q", g.State)
	}
	if s := observe(t, p, "alice", done.Receipts[0]); s.State != api.WorkStateFailed || s.Failure == nil || s.Failure.Cause != api.FailureCauseDependency {
		t.Fatalf("a member of a cancelled group: %+v", s)
	}
	// A committing or committed group commits; the cancel is too late.
	committed := submitSet(t, alice, api.JobSet{Group: true, Members: []api.SetMember{member(p, "w1", `{}`), member(p, "w2", `{}`)}})
	finish(t, p, committed.Receipts[0].OperationID, job.StateComplete)
	finish(t, p, committed.Receipts[1].OperationID, job.StateComplete)
	if _, err := p.changeGroup(committed.Group, func(g *groupRecord) error { g.State = groupCommitting; return nil }); err != nil {
		t.Fatal(err)
	}
	if c, _ := alice.CancelWork(committed.Receipts[0].Identity); c.Outcome != api.CancellationOutcomeAlreadyTerminal {
		t.Fatalf("cancel of a committing member: %+v", c)
	}
	p.treePass(context.Background())
	if g, _ := p.readGroup(committed.Group); g.State != groupCommitted {
		t.Fatalf("a committing group became %q", g.State)
	}
	if c, _ := alice.CancelWork(committed.Receipts[0].Identity); c.Outcome != api.CancellationOutcomeAlreadyTerminal {
		t.Fatalf("cancel of a committed member: %+v", c)
	}
}

// JOB-Y3: a dependency holds its dependent; its failure fails the dependent
// with cause dependency, and on terminal waits for the end only.
func TestDependenciesGateAndFail(t *testing.T) {
	p, _ := openSetProvider(t)
	alice := p.Bind("alice")
	a, b, c := member(p, "a", `{}`), member(p, "b", `{}`), member(p, "c", `{}`)
	b.After = []string{"member:1"}
	c.After, c.On = []string{"member:1"}, api.DependencyOnTerminal
	v := submitSet(t, alice, api.JobSet{Members: []api.SetMember{a, b, c}})
	store := p.executorStore(context.Background())
	offered := func() []string {
		orphans, _ := store.Orphans()
		var ids []string
		for _, r := range orphans {
			ids = append(ids, r.ID)
		}
		return ids
	}
	if ids := offered(); len(ids) != 1 || ids[0] != v.Receipts[0].OperationID {
		t.Fatalf("offered before the dependency ended: %v", ids)
	}
	if _, err := store.Claim(v.Receipts[1].OperationID, "runner", time.Minute); !errors.Is(err, job.ErrLeaseHeld) {
		t.Fatalf("a waiting job was claimable: %v", err)
	}
	if s := observe(t, p, "alice", v.Receipts[1]); s.Waiting != "dependency" {
		t.Fatalf("waiting word: %+v", s)
	}
	finish(t, p, v.Receipts[0].OperationID, job.StateFailed)
	p.treePass(context.Background())
	s := observe(t, p, "alice", v.Receipts[1])
	if s.State != api.WorkStateFailed || s.Failure == nil || s.Failure.Cause != api.FailureCauseDependency {
		t.Fatalf("dependent of a failed job: %+v", s)
	}
	if ids := offered(); !slices.Contains(ids, v.Receipts[2].OperationID) {
		t.Fatalf("on terminal did not start after the end: %v", ids)
	}
}

// JOB-Y6, JOB-Y7, JOB-Y9: children are found by query, the tree rolls up,
// and cancelling a parent cancels every descendant.
func TestParentChildrenTreeAndCascadingCancel(t *testing.T) {
	p, _ := openSetProvider(t)
	alice := p.Bind("alice")
	parent := accept(t, alice, submission(p, "parent"))
	c1, c2, grandchild := member(p, "c1", `{}`), member(p, "c2", `{}`), member(p, "g1", `{}`)
	c1.Parent, c2.Parent, grandchild.Parent = parent.OperationID, parent.OperationID, "member:1"
	v := submitSet(t, alice, api.JobSet{Members: []api.SetMember{c1, c2, grandchild}})
	ops := p.BindOperations("alice")
	page, err := ops.Children(parent.Identity, "")
	if err != nil || page.Outcome != api.InventoryOutcomePage || len(page.Snapshots) != 2 || !page.Complete {
		t.Fatalf("children: %+v %v", page, err)
	}
	if foreign, _ := p.BindOperations("bob").Children(parent.Identity, ""); len(foreign.Snapshots) != 0 {
		t.Fatal("another program listed the children")
	}
	finish(t, p, v.Receipts[1].OperationID, job.StateComplete)
	tree, err := ops.Tree(parent.Identity)
	if err != nil || tree.Outcome != api.ObservationOutcomeObserved || len(tree.Nodes) != 4 || !tree.Complete {
		t.Fatalf("tree: %+v %v", tree, err)
	}
	if tree.Nodes[0].Snapshot.Receipt.OperationID != parent.OperationID || tree.Progress != (api.WorkProgress{Done: 1, Total: 4}) {
		t.Fatalf("roll-up: %+v", tree)
	}
	if c, _ := alice.CancelWork(parent.Identity); c.Outcome != api.CancellationOutcomeRequested {
		t.Fatalf("cancel parent: %+v", c)
	}
	for _, r := range []api.Receipt{v.Receipts[0], v.Receipts[2]} {
		if s := observe(t, p, "alice", r); !s.CancellationRequested {
			t.Fatalf("a descendant kept running: %+v", s)
		}
	}
	if s := observe(t, p, "alice", v.Receipts[1]); s.State != api.WorkStateComplete {
		t.Fatal("a finished child changed")
	}
	cancelled := member(p, "late", `{}`)
	cancelled.Parent = parent.OperationID
	if v, _ := alice.SubmitSet(api.JobSet{Members: []api.SetMember{cancelled}}); v.Outcome != api.AcceptanceOutcomeInvalid {
		t.Fatalf("a cancelled parent took a child: %+v", v)
	}
}

// JOB-Y2: a crash after the set journal and before its members recovers the
// whole set at the next start.
func TestSetRecoversAfterCrashBetweenJournalAndMembers(t *testing.T) {
	for _, point := range []string{"after-set-journal", "after-first-set-member", "before-set-reply"} {
		t.Run(point, func(t *testing.T) {
			p, root := openSetProvider(t)
			set := api.JobSet{Group: true, Members: []api.SetMember{member(p, "m1", `{}`), member(p, "m2", `{}`), member(p, "m3", `{}`)}}
			p.fault = func(at string) error {
				if at == point {
					return errors.New("killed")
				}
				return nil
			}
			if v, _ := p.Bind("alice").SubmitSet(set); v.Outcome != api.AcceptanceOutcomeUnknown {
				t.Fatalf("fault answer: %+v", v)
			}
			p, err := OpenWithExecutor(root, "logical-owner", setExecutor{})
			if err != nil {
				t.Fatal(err)
			}
			if jobs(t, root) != 3 {
				t.Fatalf("recovery materialized %d of 3 members", jobs(t, root))
			}
			v := submitSet(t, p.Bind("alice"), set)
			if jobs(t, root) != 3 || v.Group == "" {
				t.Fatal("replay after recovery admitted more work")
			}
			names, _ := filepath.Glob(filepath.Join(root, "acceptance", "groups", "*.json"))
			if len(names) != 1 {
				t.Fatalf("groups: %v", names)
			}
		})
	}
}

// The tree clock passes on the store's change events: a member that fails
// cancels the rest of its group as soon as the failure is written, well
// inside the 60 s safety signal, with no clock of its own.
func TestTreeClockAdvancesOnTheStoresChangeEvents(t *testing.T) {
	p, _ := openSetProvider(t)
	alice := p.Bind("alice")
	v := submitSet(t, alice, api.JobSet{Group: true, Members: []api.SetMember{member(p, "c1", `{}`), member(p, "c2", `{}`)}})
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.treeClock(ctx)
	}()
	defer func() { stop(); <-done }()
	changes := p.store.WatchChanges()
	defer changes.Close()

	start := time.Now()
	finish(t, p, v.Receipts[0].OperationID, job.StateFailed)
	for !observe(t, p, "alice", v.Receipts[1]).CancellationRequested {
		select {
		case <-changes.Changes():
		case <-t.Context().Done():
			t.Fatal("the failed member did not cancel its group")
		}
	}
	if took := time.Since(start); took >= 10*time.Second {
		t.Fatalf("the group cancelled after %s, at a safety signal rather than the write", took)
	}
	if g, _ := p.readGroup(v.Group); g.State != groupFailed {
		t.Fatalf("group state %q", g.State)
	}
}
