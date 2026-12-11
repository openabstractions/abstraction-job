package acceptanceprovider

import (
	"context"
	"errors"
	"runtime"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// JOB-Y2, JOB-Y8: through the receiving boundary, a set is decided as Submit
// of each member's kind; one refused kind admits no member.
func TestSubmitSetIsDecidedAsSubmitOfEachKind(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("program proof is refused on this platform before any policy runs")
	}
	p, root := openSetProvider(t)
	policy := func(ctx context.Context, _ *identity.Peer, service, method string) error {
		if kind, ok := SubmitKind(ctx); ok && kind == "inference" {
			return errors.New("inference not permitted")
		}
		return nil
	}
	download, inference := member(p, "d1", `{}`), member(p, "i1", `{}`)
	inference.Submission.Kind = "inference"
	if err := methodExchange(t, p, policy, func(transport listen.FrameClient) {
		v, err := api.NewRecoverableAcceptanceClient(transport).SubmitSet(api.JobSet{Members: []api.SetMember{download, inference}})
		if err != nil || v.Outcome != api.AcceptanceOutcomeForbidden || len(v.Receipts) != 0 {
			t.Fatalf("mixed set: %+v %v", v, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if jobs(t, root) != 0 {
		t.Fatal("a refused kind admitted a member")
	}
	if err := methodExchange(t, p, policy, func(transport listen.FrameClient) {
		v, err := api.NewRecoverableAcceptanceClient(transport).SubmitSet(api.JobSet{Members: []api.SetMember{download}})
		if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
			t.Fatalf("permitted set: %+v %v", v, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
}

// JOB-Y8, JOB-Y9: another caller can neither read, follow nor cancel a tree.
func TestAnotherCallerCannotReachATree(t *testing.T) {
	p, _ := openSetProvider(t)
	alice := p.Bind("alice")
	parent := accept(t, alice, submission(p, "parent"))
	child := member(p, "child", `{}`)
	child.Parent = parent.OperationID
	v := submitSet(t, alice, api.JobSet{Members: []api.SetMember{child}})
	bob, bobOps := p.Bind("bob"), p.BindOperations("bob")
	if page, _ := bobOps.Children(parent.Identity, ""); page.Outcome == api.InventoryOutcomePage || len(page.Snapshots) != 0 {
		t.Fatalf("bob listed alice's children: %+v", page)
	}
	if tree, _ := bobOps.Tree(parent.Identity); tree.Outcome == api.ObservationOutcomeObserved || len(tree.Nodes) != 0 {
		t.Fatalf("bob read alice's tree: %+v", tree)
	}
	if follow, _ := bobOps.FollowWork(parent.Identity, "", 0); follow.Snapshot != nil {
		t.Fatalf("bob followed alice's tree: %+v", follow)
	}
	if c, _ := bob.CancelWork(parent.Identity); c.Outcome == api.CancellationOutcomeRequested {
		t.Fatal("bob cancelled alice's parent")
	}
	if s := observe(t, p, "alice", v.Receipts[0]); s.CancellationRequested {
		t.Fatal("bob's cancel reached alice's child")
	}
	// Bob cannot make his own work a child of, or wait for, alice's.
	mine := member(p, "bobs", `{}`)
	mine.After = []string{v.Receipts[0].OperationID}
	if r, _ := bob.SubmitSet(api.JobSet{Members: []api.SetMember{mine}}); r.Outcome != api.AcceptanceOutcomeForbidden {
		t.Fatalf("bob depended on alice's work: %+v", r)
	}
}

// JOB-Y2: a Submit of a member's key while its set is only partly written
// completes the set first and answers with the set's operation; the member is
// never admitted on its own.
func TestSubmitOfAPendingSetMemberCompletesTheSet(t *testing.T) {
	p, root := openSetProvider(t)
	set := api.JobSet{Group: true, Members: []api.SetMember{member(p, "p1", `{}`), member(p, "p2", `{}`)}}
	p.fault = func(at string) error {
		if at == "after-first-set-member" {
			return errors.New("interrupted")
		}
		return nil
	}
	if v, _ := p.Bind("alice").SubmitSet(set); v.Outcome != api.AcceptanceOutcomeUnknown {
		t.Fatalf("fault answer: %+v", v)
	}
	p.fault = nil
	alone := accept(t, p.Bind("alice"), set.Members[1].Submission)
	v := submitSet(t, p.Bind("alice"), set)
	if alone.OperationID != v.Receipts[1].OperationID || jobs(t, root) != 2 {
		t.Fatalf("the member was admitted outside its set: %s vs %s, %d jobs", alone.OperationID, v.Receipts[1].OperationID, jobs(t, root))
	}
}
