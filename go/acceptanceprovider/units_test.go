package acceptanceprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Units of work (JOB-Y10, JOB-Y11). Every test reaches the provider through
// generated client frames and the provider's own dispatch.

// openUnitProvider closes the provider's listing sessions before its folder
// is removed.
func openUnitProvider(t *testing.T) (*Provider, string) {
	t.Helper()
	p, root := openSetProvider(t)
	t.Cleanup(func() { _ = p.CloseInventory() })
	return p, root
}

func operatorAs(p *Provider, permit permitFunc) *api.JobOperatorClient {
	return api.NewJobOperatorClient(frames{p, "operator", permit})
}

func acceptanceAs(p *Provider, scope string) *api.RecoverableAcceptanceClient {
	return api.NewRecoverableAcceptanceClient(frames{p, scope, granting(accessAllowed)})
}

func labelled(p *Provider, key, label string) api.SetMember {
	m := member(p, key, `{"file":"`+key+`"}`)
	m.Submission.Label = label
	return m
}

// allUnits pages through ListAccountUnits and returns each page.
func allUnits(t *testing.T, operator *api.JobOperatorClient, limit int64) [][]api.WorkUnit {
	t.Helper()
	var pages [][]api.WorkUnit
	for cursor, first := "", true; first || cursor != ""; first = false {
		page, err := operator.ListAccountUnits(cursor, limit)
		if err != nil || page.Outcome != api.InventoryOutcomePage {
			t.Fatalf("unit page: %+v %v", page, err)
		}
		if page.Complete != (page.Next == "") {
			t.Fatalf("a page's next and complete disagree: %+v", page)
		}
		pages = append(pages, page.Units)
		cursor = page.Next
	}
	return pages
}

func unitsByHead(t *testing.T, pages [][]api.WorkUnit) map[string]api.WorkUnit {
	t.Helper()
	out := map[string]api.WorkUnit{}
	for _, page := range pages {
		for _, u := range page {
			if _, twice := out[u.Head]; twice {
				t.Fatalf("unit %s listed twice", u.Head)
			}
			out[u.Head] = u
		}
	}
	return out
}

// running claims a record and reports progress as its executor would.
func running(t *testing.T, p *Provider, id string, done, total int64) {
	t.Helper()
	held, err := p.store.Claim(id, "test-runner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.store.Update(id, held.Lease.Epoch, func(r *job.Record) error {
		r.Progress.Done, r.Progress.Total = done, total
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func lowest(receipts ...api.Receipt) string {
	ids := make([]string, len(receipts))
	for i, r := range receipts {
		ids[i] = r.OperationID
	}
	return slices.Min(ids)
}

func TestListAccountUnitsFoldsGroupsAndChildren(t *testing.T) {
	p, root := openUnitProvider(t)
	set := api.JobSet{Group: true, Label: "Model A", Members: []api.SetMember{labelled(p, "a1", "file one"), labelled(p, "a2", "file two"), labelled(p, "a3", "file three")}}
	group := submitSet(t, acceptanceAs(p, "program-a"), set)
	bob := acceptanceAs(p, "program-b")
	parentSubmission := submission(p, "b-parent")
	parentSubmission.Label = "bob's parent"
	parent := accept(t, bob, parentSubmission)
	c1, c2 := member(p, "b-c1", `{}`), member(p, "b-c2", `{}`)
	c1.Parent, c2.Parent = parent.OperationID, parent.OperationID
	children := submitSet(t, bob, api.JobSet{Members: []api.SetMember{c1, c2}})
	plainSubmission := submission(p, "b-plain")
	plainSubmission.Label = "bob's plain job"
	plain := accept(t, bob, plainSubmission)
	for i, r := range group.Receipts {
		running(t, p, r.OperationID, int64(10*(i+1)), 100)
	}
	finish(t, p, children.Receipts[0].OperationID, job.StateComplete)

	operator := operatorAs(p, granting(accessAllowed))
	pages := allUnits(t, operator, 64)
	units := unitsByHead(t, pages)
	if len(units) != 3 {
		t.Fatalf("units %+v", units)
	}
	g := units[lowest(group.Receipts...)]
	if !g.Group || g.Operations != 3 || !g.Complete || g.Label != "Model A" || g.State != api.WorkStateRunning || g.Progress != (api.WorkProgress{Done: 60, Total: 300}) {
		t.Fatalf("group unit %+v", g)
	}
	tree := units[parent.OperationID]
	if tree.Group || tree.Operations != 3 || tree.Label != "bob's parent" || tree.State != api.WorkStatePending || tree.Progress != (api.WorkProgress{Done: 1, Total: 3}) {
		t.Fatalf("parent unit %+v", tree)
	}
	alone := units[plain.OperationID]
	if alone.Group || alone.Operations != 1 || alone.Label != "bob's plain job" {
		t.Fatalf("plain unit %+v", alone)
	}
	raw, _ := json.Marshal(pages)
	for _, leak := range []string{"program-a", "program-b", filepath.ToSlash(root), root} {
		if bytes.Contains(raw, []byte(leak)) {
			t.Fatalf("a unit names %q: %s", leak, raw)
		}
	}
}

func TestReadAccountUnitReturnsGroupMembersAtDepthZero(t *testing.T) {
	p, _ := openUnitProvider(t)
	m4 := member(p, "m4", `{}`)
	m4.Parent = "member:2"
	m5 := member(p, "m5", `{}`)
	m5.Parent = "member:4"
	v := submitSet(t, acceptanceAs(p, "alice"), api.JobSet{Group: true, Members: []api.SetMember{member(p, "m1", `{}`), member(p, "m2", `{}`), member(p, "m3", `{}`), m4, m5}})
	r := v.Receipts
	depthZero := []string{r[0].OperationID, r[1].OperationID, r[2].OperationID}
	slices.Sort(depthZero)
	var want []string
	for _, id := range depthZero {
		want = append(want, id)
		if id == r[1].OperationID {
			want = append(want, r[3].OperationID, r[4].OperationID)
		}
	}
	operator := operatorAs(p, granting(accessAllowed))
	var first []byte
	for _, receipt := range r {
		tree, err := operator.ReadAccountUnit(receipt.OperationID)
		if err != nil || tree.Outcome != api.ObservationOutcomeObserved || !tree.Complete || len(tree.Nodes) != 5 {
			t.Fatalf("unit of %s: %+v %v", receipt.OperationID, tree, err)
		}
		var got []string
		for _, n := range tree.Nodes {
			got = append(got, n.Snapshot.Receipt.OperationID)
			if n.Group != v.Group {
				t.Fatalf("node group %q, want %q", n.Group, v.Group)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("node order %v, want %v", got, want)
		}
		for i, n := range tree.Nodes {
			wantParent, wantDepth := "", int64(0)
			switch n.Snapshot.Receipt.OperationID {
			case r[3].OperationID:
				wantParent, wantDepth = r[1].OperationID, 1
			case r[4].OperationID:
				wantParent, wantDepth = r[3].OperationID, 2
			}
			if n.Parent != wantParent || n.Depth != wantDepth {
				t.Fatalf("node %d: parent %q depth %d", i, n.Parent, n.Depth)
			}
		}
		raw, _ := json.Marshal(tree)
		if first == nil {
			first = raw
		} else if !bytes.Equal(first, raw) {
			t.Fatal("two ids of one unit read different trees")
		}
	}
	units := unitsByHead(t, allUnits(t, operator, 64))
	if u, ok := units[depthZero[0]]; len(units) != 1 || !ok || u.Operations != 5 {
		t.Fatalf("the group listed as %+v", units)
	}
	if tree, _ := operator.ReadAccountUnit("1-absent"); tree.Outcome != api.ObservationOutcomeUnknown || len(tree.Nodes) != 0 {
		t.Fatalf("absent id %+v", tree)
	}
	if tree, _ := operator.ReadAccountUnit("NOT/an id"); tree.Outcome != api.ObservationOutcomeInvalid || len(tree.Nodes) != 0 {
		t.Fatalf("malformed id %+v", tree)
	}
}

func TestGroupUnitStateFollowsTheGroupRecord(t *testing.T) {
	p, _ := openUnitProvider(t)
	alice := acceptanceAs(p, "alice")
	operator := operatorAs(p, granting(accessAllowed))
	unitOf := func(r api.Receipt) api.WorkUnit {
		t.Helper()
		units := unitsByHead(t, allUnits(t, operator, 64))
		for _, u := range units {
			tree, _ := operator.ReadAccountUnit(u.Head)
			for _, n := range tree.Nodes {
				if n.Snapshot.Receipt.OperationID == r.OperationID {
					return u
				}
			}
		}
		t.Fatalf("no unit holds %s", r.OperationID)
		return api.WorkUnit{}
	}
	newGroup := func(prefix string) api.SetAcceptance {
		return submitSet(t, alice, api.JobSet{Group: true, Members: []api.SetMember{member(p, prefix+"1", `{}`), member(p, prefix+"2", `{}`), member(p, prefix+"3", `{}`)}})
	}

	// open: pending until a member leaves pending, then running.
	open := newGroup("open")
	if u := unitOf(open.Receipts[0]); u.State != api.WorkStatePending {
		t.Fatalf("an untouched open group: %+v", u)
	}
	running(t, p, open.Receipts[1].OperationID, 1, 10)
	if u := unitOf(open.Receipts[0]); u.State != api.WorkStateRunning {
		t.Fatalf("an open group with a running member: %+v", u)
	}

	// committing reads running; committed reads complete.
	commit := newGroup("commit")
	for _, r := range commit.Receipts[:2] {
		finish(t, p, r.OperationID, job.StateComplete)
	}
	if u := unitOf(commit.Receipts[0]); u.State != api.WorkStateRunning || u.Waiting != "" {
		t.Fatalf("staged members with one still pending: %+v", u)
	}
	if _, err := p.changeGroup(commit.Group, func(g *groupRecord) error { g.State = groupCommitting; return nil }); err != nil {
		t.Fatal(err)
	}
	if u := unitOf(commit.Receipts[0]); u.State != api.WorkStateRunning {
		t.Fatalf("a committing group: %+v", u)
	}
	if _, err := p.changeGroup(commit.Group, func(g *groupRecord) error { g.State = groupOpen; return nil }); err != nil {
		t.Fatal(err)
	}
	finish(t, p, commit.Receipts[2].OperationID, job.StateComplete)
	p.treePass(context.Background())
	if u := unitOf(commit.Receipts[0]); u.State != api.WorkStateComplete || u.Progress != (api.WorkProgress{Done: 3, Total: 3}) {
		t.Fatalf("a committed group: %+v", u)
	}

	// failed: the failure is the member's own, never a dependency.
	failed := newGroup("failed")
	finish(t, p, failed.Receipts[2].OperationID, job.StateFailed)
	p.treePass(context.Background())
	if u := unitOf(failed.Receipts[0]); u.State != api.WorkStateFailed || u.Failure == nil || u.Failure.Cause == api.FailureCauseDependency {
		t.Fatalf("a failed group: %+v", u)
	}

	// failed by a cancelled member reads cancelled.
	cancelled := newGroup("cancel")
	if c, err := alice.CancelWork(cancelled.Receipts[1].Identity); err != nil || c.Outcome != api.CancellationOutcomeRequested {
		t.Fatalf("cancel: %+v %v", c, err)
	}
	if u := unitOf(cancelled.Receipts[0]); !u.CancellationRequested {
		t.Fatalf("a group with a cancelled member: %+v", u)
	}
	finish(t, p, cancelled.Receipts[1].OperationID, job.StateCancelled)
	p.treePass(context.Background())
	if g, _ := p.readGroup(cancelled.Group); g.State != groupFailed {
		t.Fatalf("group state %q", g.State)
	}
	if u := unitOf(cancelled.Receipts[0]); u.State != api.WorkStateCancelled {
		t.Fatalf("a group failed by a cancelled member: %+v", u)
	}
}

// switchPermit answers each call with the access it holds at that moment and
// counts the calls it decided.
type switchPermit struct {
	mu    sync.Mutex
	now   access
	calls int
}

func (s *switchPermit) set(a access) { s.mu.Lock(); s.now = a; s.mu.Unlock() }
func (s *switchPermit) permit(service, method, _ string) access {
	s.mu.Lock()
	defer s.mu.Unlock()
	if service == OperatorService {
		s.calls++
	}
	return s.now
}

func TestAccountUnitReadsAreDecidedPerCall(t *testing.T) {
	p, _ := openUnitProvider(t)
	v := submitSet(t, acceptanceAs(p, "alice"), api.JobSet{Group: true, Members: []api.SetMember{member(p, "d1", `{}`), member(p, "d2", `{}`)}})
	accept(t, acceptanceAs(p, "bob"), submission(p, "d3"))
	held := v.Receipts[0].OperationID

	decision := &switchPermit{now: accessAllowed}
	operator := operatorAs(p, decision.permit)
	page, err := operator.ListAccountUnits("", 1)
	if err != nil || page.Outcome != api.InventoryOutcomePage || page.Next == "" {
		t.Fatalf("permitted first page %+v %v", page, err)
	}
	if tree, _ := operator.ReadAccountUnit(held); tree.Outcome != api.ObservationOutcomeObserved {
		t.Fatalf("permitted read %+v", tree)
	}
	// A permit revoked between calls refuses the very next call: no permit is
	// cached in the session or the cursor.
	decision.set(accessDenied)
	if more, _ := operator.ListAccountUnits(page.Next, 1); more.Outcome != api.InventoryOutcomeForbidden || len(more.Units) != 0 || more.Next != "" {
		t.Fatalf("revoked continuation %+v", more)
	}
	if calls := decision.calls; calls != 3 {
		t.Fatalf("%d decisions for three calls", calls)
	}
	for _, c := range []struct {
		name   string
		client *api.JobOperatorClient
		list   api.InventoryOutcome
		read   api.ObservationOutcome
	}{
		{"deny", operatorAs(p, granting(accessDenied)), api.InventoryOutcomeForbidden, api.ObservationOutcomeForbidden},
		{"unavailable", operatorAs(p, granting(accessUnavailable)), api.InventoryOutcomeUnavailable, api.ObservationOutcomeUnavailable},
		{"no decision", api.NewJobOperatorClient(undecided{p, "operator"}), api.InventoryOutcomeForbidden, api.ObservationOutcomeForbidden},
		{"no caller", api.NewJobOperatorClient(frames{p, "", granting(accessAllowed)}), api.InventoryOutcomeForbidden, api.ObservationOutcomeForbidden},
	} {
		if v, err := c.client.ListAccountUnits("", 8); err != nil || v.Outcome != c.list || len(v.Units) != 0 || v.Next != "" || v.Complete {
			t.Fatalf("%s listing %+v %v", c.name, v, err)
		}
		heldTree, err1 := c.client.ReadAccountUnit(held)
		absentTree, err2 := c.client.ReadAccountUnit("1-absent")
		if err1 != nil || err2 != nil || heldTree.Outcome != c.read || len(heldTree.Nodes) != 0 {
			t.Fatalf("%s read %+v %v %v", c.name, heldTree, err1, err2)
		}
		a, _ := json.Marshal(heldTree)
		b, _ := json.Marshal(absentTree)
		if !bytes.Equal(a, b) {
			t.Fatalf("%s: a refused read tells a held id %s from an absent one %s", c.name, a, b)
		}
	}
}

func TestListAccountUnitsKeepsItsBudget(t *testing.T) {
	p, _ := openUnitProvider(t)
	alice := acceptanceAs(p, "alice")
	big := accept(t, alice, submission(p, "big"))
	for batch := range 5 {
		set := api.JobSet{}
		for i := range 60 {
			m := member(p, fmt.Sprintf("big-%d-%d", batch, i), `{}`)
			m.Parent = big.OperationID
			set.Members = append(set.Members, m)
		}
		submitSet(t, alice, set)
	}
	var small []string
	for i := range 40 {
		small = append(small, accept(t, alice, submission(p, fmt.Sprintf("small-%d", i))).OperationID)
	}
	operator := operatorAs(p, granting(accessAllowed))
	tree, err := operator.ReadAccountUnit(big.OperationID)
	if err != nil || tree.Outcome != api.ObservationOutcomeObserved || len(tree.Nodes) != MaxTreeNodes || tree.Complete {
		t.Fatalf("a unit of 301 operations read %d nodes, complete %v (%v)", len(tree.Nodes), tree.Complete, err)
	}
	// Each call reads at most the budget: every scanned journal and every
	// operation a unit reads count. A head is both scanned and read: each
	// reported one, and the one a page leaves for the next call.
	var scans, reads int
	p.fault = func(point string) error {
		switch point {
		case "unit-scan":
			scans++
		case "unit-read":
			reads++
		}
		return nil
	}
	var pages [][]api.WorkUnit
	for cursor, first := "", true; first || cursor != ""; first = false {
		scans, reads = 0, 0
		page, err := operator.ListAccountUnits(cursor, 64)
		if err != nil || page.Outcome != api.InventoryOutcomePage {
			t.Fatalf("unit page: %+v %v", page, err)
		}
		if scans+reads > unitBudget+len(page.Units)+1 {
			t.Fatalf("one call scanned %d journals and read %d operations for %d units", scans, reads, len(page.Units))
		}
		pages = append(pages, page.Units)
		cursor = page.Next
	}
	p.fault = nil
	if len(pages) < 2 {
		t.Fatalf("%d pages read more than the budget", len(pages))
	}
	for i, page := range pages {
		sum := 0
		for j, u := range page {
			sum += int(u.Operations)
			if u.Head == big.OperationID && j != 0 {
				t.Fatalf("page %d reported the large unit after another unit", i)
			}
		}
		if len(page) > 1 && sum > unitBudget {
			t.Fatalf("page %d reported %d nodes", i, sum)
		}
	}
	units := unitsByHead(t, pages)
	if u := units[big.OperationID]; u.Operations != MaxTreeNodes || u.Complete {
		t.Fatalf("large unit %+v", u)
	}
	for _, id := range small {
		if units[id].Operations != 1 {
			t.Fatalf("small unit %s missing from %d units", id, len(units))
		}
	}
	if len(units) != 41 {
		t.Fatalf("%d units, want 41", len(units))
	}

	// Each listing's cursor continues only that listing.
	work, err := operator.ListAccountWork("", 1)
	if err != nil || work.Next == "" {
		t.Fatalf("account work page %+v %v", work, err)
	}
	if v, _ := operator.ListAccountUnits(work.Next, 1); v.Outcome != api.InventoryOutcomeGap {
		t.Fatalf("a ListAccountWork cursor continued the units %+v", v)
	}
	unitPage, err := operator.ListAccountUnits("", 1)
	if err != nil || unitPage.Next == "" {
		t.Fatalf("unit page %+v %v", unitPage, err)
	}
	if v, _ := operator.ListAccountWork(unitPage.Next, 1); v.Outcome != api.InventoryOutcomeGap {
		t.Fatalf("a units cursor continued ListAccountWork %+v", v)
	}
	if v, _ := api.NewJobInventoryClient(frames{p, "operator", granting(accessAllowed)}).ListWork(unitPage.Next, 1); v.Outcome != api.InventoryOutcomeGap {
		t.Fatalf("a units cursor continued ListWork %+v", v)
	}
	// A lost reply replays the same page.
	next, err := operator.ListAccountUnits(unitPage.Next, 1)
	if err != nil || next.Outcome != api.InventoryOutcomePage {
		t.Fatalf("second unit page %+v %v", next, err)
	}
	again, _ := operator.ListAccountUnits(unitPage.Next, 1)
	a, _ := json.Marshal(next)
	b, _ := json.Marshal(again)
	if !bytes.Equal(a, b) {
		t.Fatal("a repeated cursor read another page")
	}
}

func TestCancellingAUnitHeadLeavesNothingRunning(t *testing.T) {
	p, _ := openUnitProvider(t)
	alice := acceptanceAs(p, "alice")
	// Setup's shape: one group whose first file is the others' parent, and
	// the only parentless member, its head.
	files := api.JobSet{Group: true, Label: "Model B"}
	for i := range 4 {
		m := member(p, fmt.Sprintf("file-%d", i), `{}`)
		if i > 0 {
			m.Parent = "member:1"
		}
		files.Members = append(files.Members, m)
	}
	group := submitSet(t, alice, files)
	root := accept(t, alice, submission(p, "root"))
	c, g := member(p, "child", `{}`), member(p, "grandchild", `{}`)
	c.Parent, g.Parent = root.OperationID, "member:1"
	submitSet(t, alice, api.JobSet{Members: []api.SetMember{c, g}})
	outside := accept(t, alice, submission(p, "outside"))
	running(t, p, group.Receipts[2].OperationID, 5, 10)

	operator := operatorAs(p, granting(accessAllowed))
	for _, head := range []string{group.Receipts[0].OperationID, root.OperationID} {
		if v, err := operator.CancelOperation(head); err != nil || v.Outcome != api.OperatorCancellationOutcomeRequested {
			t.Fatalf("cancel %s: %+v %v", head, v, err)
		}
		tree, _ := operator.ReadAccountUnit(head)
		if len(tree.Nodes) < 3 {
			t.Fatalf("unit of %s: %+v", head, tree)
		}
		for _, n := range tree.Nodes {
			if !n.Snapshot.CancellationRequested {
				t.Fatalf("a node of %s kept running: %+v", head, n.Snapshot)
			}
			// The executor ends each operation it was asked to cancel.
			finish(t, p, n.Snapshot.Receipt.OperationID, job.StateCancelled)
		}
	}
	p.treePass(context.Background())
	units := unitsByHead(t, allUnits(t, operator, 64))
	for _, head := range []string{group.Receipts[0].OperationID, root.OperationID} {
		if u := units[head]; u.State != api.WorkStateCancelled {
			t.Fatalf("cancelled unit %s: %+v of %+v", head, u, units)
		}
		tree, _ := operator.ReadAccountUnit(head)
		for _, n := range tree.Nodes {
			if n.Snapshot.State != api.WorkStateCancelled {
				t.Fatalf("an operation of %s is %s", head, n.Snapshot.State)
			}
		}
	}
	if u := units[outside.OperationID]; u.CancellationRequested || u.State != api.WorkStatePending {
		t.Fatalf("a cancel reached a unit outside: %+v", u)
	}
}

func TestSetLabelIsOutsideReplayEquality(t *testing.T) {
	p, root := openUnitProvider(t)
	var reported []string
	p.SetErrorReporter(func(err error) { reported = append(reported, err.Error()) })
	alice := acceptanceAs(p, "alice")
	members := func(prefix string) []api.SetMember {
		return []api.SetMember{labelled(p, prefix+"1", "first file"), labelled(p, prefix+"2", "second file")}
	}
	// The wire bounds a label's length, and the provider checks JOB-A12's
	// limits itself for a caller that reaches it without the codec.
	long := strings.Repeat("x", MaxLabelBytes+1)
	if v, err := alice.SubmitSet(api.JobSet{Group: true, Label: long, Members: members("bad")}); err == nil && v.Outcome != api.AcceptanceOutcomeInvalid {
		t.Fatalf("an over-long label: %+v", v)
	}
	for _, bad := range []string{long, "two\nlines", "tab\tinside"} {
		if bad != long {
			if v, err := alice.SubmitSet(api.JobSet{Group: true, Label: bad, Members: members("bad")}); err != nil || v.Outcome != api.AcceptanceOutcomeInvalid {
				t.Fatalf("label %q: %+v %v", bad, v, err)
			}
		}
		if v, err := p.Bind("alice").SubmitSet(api.JobSet{Group: true, Label: bad, Members: members("bad")}); err != nil || v.Outcome != api.AcceptanceOutcomeInvalid {
			t.Fatalf("label %q at the provider: %+v %v", bad, v, err)
		}
	}
	if entries, _ := os.ReadDir(filepath.Join(root, "acceptance", "sets")); jobs(t, root) != 0 || len(entries) != 0 {
		t.Fatal("an invalid label journaled a set")
	}

	set := api.JobSet{Group: true, Label: "  Model C  ", Members: members("c")}
	first := submitSet(t, alice, set)
	set.Label = "Another name"
	again := submitSet(t, alice, set)
	for i := range first.Receipts {
		if first.Receipts[i].OperationID != again.Receipts[i].OperationID {
			t.Fatal("a replay with another label admitted other operations")
		}
	}
	operator := operatorAs(p, granting(accessAllowed))
	units := unitsByHead(t, allUnits(t, operator, 64))
	if u := units[lowest(first.Receipts...)]; u.Label != "Model C" || len(units) != 1 {
		t.Fatalf("stored label %+v", units)
	}

	// A group without a label shows its head's.
	unnamed := submitSet(t, alice, api.JobSet{Group: true, Members: members("u")})
	head := lowest(unnamed.Receipts...)
	units = unitsByHead(t, allUnits(t, operator, 64))
	headLabel := "first file"
	if head == unnamed.Receipts[1].OperationID {
		headLabel = "second file"
	}
	if u := units[head]; u.Label != headLabel {
		t.Fatalf("unlabelled group %+v", u)
	}

	// A set without a group drops its label with one log line that never
	// carries the label.
	reported = nil
	loose := submitSet(t, alice, api.JobSet{Label: "Secret name", Members: members("loose")})
	if len(reported) != 1 || strings.Contains(reported[0], "Secret name") {
		t.Fatalf("log lines %q", reported)
	}
	units = unitsByHead(t, allUnits(t, operator, 64))
	for i, r := range loose.Receipts {
		if u := units[r.OperationID]; u.Group || u.Label != []string{"first file", "second file"}[i] {
			t.Fatalf("ungrouped member %+v", u)
		}
	}
	sets, _ := filepath.Glob(filepath.Join(root, "acceptance", "sets", "*.json"))
	for _, path := range sets {
		if raw, _ := os.ReadFile(path); bytes.Contains(raw, []byte("Secret name")) {
			t.Fatal("a dropped label was journaled")
		}
	}
}
