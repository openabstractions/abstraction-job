package acceptanceprovider

import (
	"testing"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Pause and Resume on the job operator (JOB-A21), through generated client
// frames and the provider's own dispatch. The runtime test with real bytes is
// abstraction-facade runtime TestPauseAndResumeReachTheUnit.

// pauseExecutor declares the download kind pausable and every other kind,
// inference among them, not.
type pauseExecutor struct{ setExecutor }

func (pauseExecutor) HonoursPause(kind string) bool { return kind == "download" }

func openPauseProvider(t *testing.T) *Provider {
	t.Helper()
	p, err := OpenWithExecutor(t.TempDir(), "logical-owner", pauseExecutor{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.CloseInventory() })
	return p
}

func intentOf(t *testing.T, p *Provider, id string) *job.Intent {
	t.Helper()
	r, err := p.store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	return r.Intent
}

func unitWaiting(t *testing.T, operator *api.JobOperatorClient, id string) map[string]string {
	t.Helper()
	tree, err := operator.ReadAccountUnit(id)
	if err != nil || tree.Outcome != api.ObservationOutcomeObserved {
		t.Fatalf("read unit %s: %+v %v", id, tree, err)
	}
	out := map[string]string{}
	for _, n := range tree.Nodes {
		out[n.Snapshot.Receipt.OperationID] = n.Snapshot.Waiting
	}
	return out
}

func wantIntent(t *testing.T, operator *api.JobOperatorClient, pause bool, id string, want api.OperatorIntentOutcome) {
	t.Helper()
	call, name := operator.ResumeOperation, "resume"
	if pause {
		call, name = operator.PauseOperation, "pause"
	}
	got, err := call(id)
	if err != nil || got.Outcome != want {
		t.Fatalf("%s %s: %+v %v, want %s", name, id, got, err, want)
	}
}

// Pause reaches the group's members and their children, records intent only
// on the kind that honours it, and Resume undoes it from any member. Each
// paused job reads intent:paused; the inference member keeps running.
func TestPauseAndResumeKeepToPausableKinds(t *testing.T) {
	p := openPauseProvider(t)
	app := acceptanceAs(p, "program-a")
	inf := member(p, "inference-member", `{"prompt":"x"}`)
	inf.Submission.Kind = "inference"
	set := submitSet(t, app, api.JobSet{Group: true, Label: "Model P", Members: []api.SetMember{member(p, "file-1", `{"f":1}`), member(p, "file-2", `{"f":2}`), inf}})
	var downloads []string
	inference := ""
	for _, r := range set.Receipts {
		if r.Identity.Key == "inference-member" {
			inference = r.OperationID
		} else {
			downloads = append(downloads, r.OperationID)
		}
	}
	child := member(p, "file-1-part", `{"f":"1p"}`)
	child.Parent = downloads[0]
	children := submitSet(t, app, api.JobSet{Members: []api.SetMember{child}})
	downloads = append(downloads, children.Receipts[0].OperationID)
	for _, id := range append([]string{inference}, downloads...) {
		running(t, p, id, 10, 100)
	}
	operator := operatorAs(p, granting(accessAllowed))
	head := lowest(set.Receipts...)

	wantIntent(t, operator, true, head, api.OperatorIntentOutcomeRequested)
	words := unitWaiting(t, operator, head)
	for _, id := range downloads {
		if i := intentOf(t, p, id); i == nil || i.Want != job.WantPause || i.By != "operator" {
			t.Fatalf("download %s intent %+v", id, i)
		}
		if words[id] != "intent:paused" {
			t.Fatalf("paused download %s reads waiting %q", id, words[id])
		}
	}
	if i := intentOf(t, p, inference); i != nil {
		t.Fatalf("the inference member took intent %+v", i)
	}
	if words[inference] == "intent:paused" {
		t.Fatal("the inference member reads paused")
	}
	before := *intentOf(t, p, downloads[1])
	wantIntent(t, operator, true, downloads[2], api.OperatorIntentOutcomeRequested)
	if after := *intentOf(t, p, downloads[1]); after != before {
		t.Fatalf("pausing a paused unit changed %+v to %+v", before, after)
	}

	// Resume from a member reaches the whole unit.
	wantIntent(t, operator, false, downloads[1], api.OperatorIntentOutcomeRequested)
	words = unitWaiting(t, operator, head)
	for _, id := range downloads {
		if i := intentOf(t, p, id); i == nil || i.Want != job.WantRun {
			t.Fatalf("resumed download %s intent %+v", id, i)
		}
		if words[id] == "intent:paused" {
			t.Fatalf("resumed download %s still reads paused", id)
		}
	}
	before = *intentOf(t, p, downloads[0])
	wantIntent(t, operator, false, head, api.OperatorIntentOutcomeRequested)
	if after := *intentOf(t, p, downloads[0]); after != before {
		t.Fatalf("resuming a running unit changed %+v to %+v", before, after)
	}
	if i := intentOf(t, p, inference); i != nil {
		t.Fatalf("resume reached the inference member %+v", i)
	}

	// A unit holding no pausable kind is unsupported and records nothing.
	alone := inf
	alone.Submission.Identity.Key = "inference-alone"
	lone := submitSet(t, app, api.JobSet{Members: []api.SetMember{alone}}).Receipts[0].OperationID
	wantIntent(t, operator, true, lone, api.OperatorIntentOutcomeUnsupported)
	wantIntent(t, operator, false, lone, api.OperatorIntentOutcomeUnsupported)
	if i := intentOf(t, p, lone); i != nil {
		t.Fatalf("an unsupported pause recorded %+v", i)
	}

	// A cancel intent is kept: the answer is cancel_requested.
	cancelled := accept(t, app, submission(p, "cancel-me"))
	running(t, p, cancelled.OperationID, 1, 100)
	if v, err := operator.CancelOperation(cancelled.OperationID); err != nil || v.Outcome != api.OperatorCancellationOutcomeRequested {
		t.Fatalf("cancel %+v %v", v, err)
	}
	wantIntent(t, operator, true, cancelled.OperationID, api.OperatorIntentOutcomeCancelRequested)
	wantIntent(t, operator, false, cancelled.OperationID, api.OperatorIntentOutcomeCancelRequested)
	if i := intentOf(t, p, cancelled.OperationID); i == nil || i.Want != job.WantCancel {
		t.Fatalf("the cancel intent became %+v", i)
	}

	// Finished work, an absent id and a malformed one.
	done := accept(t, app, submission(p, "done"))
	finish(t, p, done.OperationID, job.StateComplete)
	wantIntent(t, operator, true, done.OperationID, api.OperatorIntentOutcomeAlreadyTerminal)
	wantIntent(t, operator, true, "1-absent", api.OperatorIntentOutcomeUnknown)
	wantIntent(t, operator, false, "NOT/an id", api.OperatorIntentOutcomeInvalid)
}

// The rule decides before any record is read: a refused or undecidable call
// answers alike for a held and an absent id and records nothing (JOB-A21).
func TestPauseAndResumeAreDecidedBeforeAnyRead(t *testing.T) {
	p := openPauseProvider(t)
	held := accept(t, acceptanceAs(p, "program-a"), submission(p, "held")).OperationID
	running(t, p, held, 1, 100)
	for _, a := range []access{accessDenied, accessUnavailable} {
		var asked []string
		operator := operatorAs(p, func(service, method, kind string) access {
			asked = append(asked, service+"#"+method)
			return a
		})
		want := api.OperatorIntentOutcomeForbidden
		if a == accessUnavailable {
			want = api.OperatorIntentOutcomeUnavailable
		}
		for _, id := range []string{held, "1-absent"} {
			wantIntent(t, operator, true, id, want)
			wantIntent(t, operator, false, id, want)
		}
		if len(asked) != 4 || asked[0] != OperatorService+"#PauseOperation" || asked[1] != OperatorService+"#ResumeOperation" {
			t.Fatalf("decisions asked %v", asked)
		}
		if i := intentOf(t, p, held); i != nil {
			t.Fatalf("a refused call recorded %+v", i)
		}
	}
}
