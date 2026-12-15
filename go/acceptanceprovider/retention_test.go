package acceptanceprovider

import (
	"context"
	"encoding/base64"
	"fmt"
	"github.com/openabstractions/abstraction-job/go/internal/personfolders"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// monthLater is when a retention pass runs: a month after the work, well
// past the day of retention the passes here grant.
const monthLater = 30 * 24 * time.Hour

func requestJournals(t *testing.T, p *Provider) int {
	t.Helper()
	entries, err := os.ReadDir(p.requests())
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".json") {
			n++
		}
	}
	return n
}

// A thousand finished operations past their retention are collected and
// their journals and records retired, so the next start reads only the one
// operation still live. Two finished operations go through the product path,
// one complete with a linked result and one failed, and the rest are copies
// of their files under new keys and operation IDs.
func TestRetentionStartReadsOnlyLiveWorkAfterAThousandFinished(t *testing.T) {
	const finished = 1000
	root := personfolders.TempDir(t)
	executor := collectingExecutor{linkExecutor{testExecutor: testExecutor{profile: "result-v1"}, root: root}}
	first, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	ends := 0
	first.SetOnEnded(func() { ends++ })
	store := first.executorStore(t.Context())
	local := localBinding(t)
	binding := first.BindBinding(local)
	if err := os.MkdirAll(filepath.Join(root, "results"), 0700); err != nil {
		t.Fatal(err)
	}
	templates := make([]api.Receipt, 2)
	for i := range templates {
		receipt := accept(t, binding, submission(first, fmt.Sprintf("finished-%d", i)))
		held, err := store.Claim(receipt.OperationID, "worker", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		state := job.StateFailed
		if i == 0 {
			state = job.StateComplete
			if err := os.WriteFile(filepath.Join(root, "results", receipt.OperationID), []byte("result"), 0600); err != nil {
				t.Fatal(err)
			}
			// LinkResult gave the result a name that is gone again.
			if err := first.recordResultLinked(local.Scope, receipt.Identity); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := store.Update(receipt.OperationID, held.Lease.Epoch, func(r *job.Record) error { r.State = state; return nil }); err != nil {
			t.Fatal(err)
		}
		templates[i] = receipt
	}
	if ends != len(templates) {
		t.Fatalf("the ended function heard %d of %d ends", ends, len(templates))
	}
	for i := len(templates); i < finished; i++ {
		seedFinishedCopy(t, first, local.Scope, templates[i%2], fmt.Sprintf("finished-%d", i), fmt.Sprintf("%s-%020x", strings.SplitN(templates[0].OperationID, "-", 2)[0], i))
	}
	p, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	if n := requestJournals(t, p); n != finished {
		t.Fatalf("seeded %d of %d journals", n, finished)
	}
	live := accept(t, p.BindBinding(local), submission(p, "live"))
	removed, err := p.CollectTmp(t.Context(), time.Now().Add(monthLater), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	results, journals := 0, 0
	for _, r := range removed {
		if r.Journal {
			journals++
		} else {
			results++
		}
	}
	if results != finished/2 || journals != finished {
		t.Fatalf("removed %d results and retired %d journals", results, journals)
	}
	reopened, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	if n := requestJournals(t, reopened); n != 1 {
		t.Fatalf("the start read %d journals", n)
	}
	if n := jobs(t, root); n != 1 {
		t.Fatalf("the store holds %d records", n)
	}
	if len(reopened.subjects) != 1 {
		t.Fatalf("the start indexed %d operations", len(reopened.subjects))
	}
	if _, found := reopened.subjects[live.OperationID]; !found {
		t.Fatal("the live operation was not indexed")
	}
}

// seedFinishedCopy writes the journal, record and result of template again
// under key and operation, as the product path wrote them for template.
func seedFinishedCopy(t *testing.T, p *Provider, scope string, template api.Receipt, key, operation string) {
	t.Helper()
	spec := func(id string) string {
		return base64.StdEncoding.EncodeToString([]byte(`{"private_destination":"` + id + `"}`))
	}
	swap := strings.NewReplacer(
		`"Key":"`+template.Identity.Key+`"`, `"Key":"`+key+`"`,
		spec(template.OperationID), spec(operation),
		template.OperationID, operation,
	)
	copyFile := func(from, to string) {
		raw, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(to, []byte(swap.Replace(string(raw))), 0600); err != nil {
			t.Fatal(err)
		}
	}
	id := template.Identity
	copyFile(p.requestPath(scope, id), p.requestPath(scope, api.RequestIdentity{Key: key, HistoryEpoch: id.HistoryEpoch}))
	copyFile(filepath.Join(p.root, "jobs", template.OperationID+".json"), filepath.Join(p.root, "jobs", operation+".json"))
	if result := filepath.Join(p.root, "results", template.OperationID); fileExists(result) {
		copyFile(result, filepath.Join(p.root, "results", operation))
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// A finished operation that live work still waits on keeps its journal and
// record past its retention, and the dependent stays waiting.
func TestRetentionKeepsFinishedWorkALiveDependentNeeds(t *testing.T) {
	root := personfolders.TempDir(t)
	executor := collectingExecutor{linkExecutor{testExecutor: testExecutor{profile: "result-v1"}, root: root}}
	p, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	alice := p.Bind("alice")
	ended := accept(t, alice, submission(p, "ended"))
	running := accept(t, alice, submission(p, "running"))
	finish(t, p, ended.OperationID, job.StateFailed)
	waiting := member(p, "waiting", `{"source":"test"}`)
	waiting.After, waiting.On = []string{ended.OperationID, running.OperationID}, api.DependencyOnTerminal
	set := submitSet(t, alice, api.JobSet{Members: []api.SetMember{waiting}})
	removed, err := p.CollectTmp(t.Context(), time.Now().Add(monthLater), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range removed {
		if r.Journal && r.OperationID == ended.OperationID {
			t.Fatal("the pass retired work a live dependent waits on")
		}
	}
	requireKept(t, filepath.Join(root, "jobs", ended.OperationID+".json"))
	p.treePass(t.Context())
	if s := observe(t, p, "alice", set.Receipts[0]); s.State == api.WorkStateFailed {
		t.Fatalf("the dependent failed: %+v", s)
	}
}

// A result something still links survives far past its retention, and so
// do its journal and record.
func TestRetentionKeepsLinkedResultPastRetention(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	if err := os.Remove(f.p.store.WorkPath(f.receipt.OperationID)); err != nil {
		t.Fatal(err)
	}
	model := filepath.Join(personfolders.TempDir(t), "model.gguf")
	if linked := f.link(t, f.local, model); linked.Outcome != api.LinkOutcomeLinked {
		t.Fatal(linked)
	}
	if removed := collectFixture(t, f, 1000*24*time.Hour, time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
	requireKept(t, f.result)
	requireKept(t, f.p.requestPath(f.local.Scope, f.id))
	requireKept(t, filepath.Join(f.p.root, "jobs", f.receipt.OperationID+".json"))
	if f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("a linked result was recorded lost")
	}
}

// A result whose links cannot be read stays past its retention, and its
// journal and record stay with it.
func TestRetentionUnreadableLinkKeepsResult(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	if err := os.Remove(f.p.store.WorkPath(f.receipt.OperationID)); err != nil {
		t.Fatal(err)
	}
	prior := tmpLinkCount
	tmpLinkCount = func(fileid.FileID) int { return 0 }
	defer func() { tmpLinkCount = prior }()
	removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(1000*24*time.Hour), time.Hour)
	if err == nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	requireKept(t, f.result)
	requireKept(t, f.p.requestPath(f.local.Scope, f.id))
	requireKept(t, filepath.Join(f.p.root, "jobs", f.receipt.OperationID+".json"))
}

// A linked result whose other name is gone stays while another owner, such
// as the model catalogue, holds the file, and so do its journal and record.
func TestRetentionKeepsResultAnotherOwnerHolds(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	if err := os.Remove(f.p.store.WorkPath(f.receipt.OperationID)); err != nil {
		t.Fatal(err)
	}
	model := filepath.Join(personfolders.TempDir(t), "model.gguf")
	if linked := f.link(t, f.local, model); linked.Outcome != api.LinkOutcomeLinked {
		t.Fatal(linked)
	}
	if err := os.Remove(model); err != nil {
		t.Fatal(err)
	}
	var asked []string
	f.p.SetResultHeld(func(path string) bool {
		asked = append(asked, path)
		return true
	})
	if removed := collectFixture(t, f, 1000*24*time.Hour, time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
	if len(asked) != 1 || asked[0] != f.result {
		t.Fatalf("asked about %q", asked)
	}
	requireKept(t, f.result)
	requireKept(t, f.p.requestPath(f.local.Scope, f.id))
	requireKept(t, filepath.Join(f.p.root, "jobs", f.receipt.OperationID+".json"))
	if f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("a held result was recorded lost")
	}
}

// Work admitted during a pass that names finished work the pass would
// retire keeps that work's journal and record, and the dependent does not
// fail.
func TestRetentionWaitsForWorkAdmittedDuringThePass(t *testing.T) {
	root := personfolders.TempDir(t)
	executor := collectingExecutor{linkExecutor{testExecutor: testExecutor{profile: "result-v1"}, root: root}}
	p, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	alice := p.Bind("alice")
	ended := accept(t, alice, submission(p, "ended"))
	finish(t, p, ended.OperationID, job.StateFailed)
	var set api.SetAcceptance
	p.fault = func(point string) error {
		if point == "before-retirement" && len(set.Receipts) == 0 {
			waiting := member(p, "waiting", `{"source":"test"}`)
			waiting.After, waiting.On = []string{ended.OperationID}, api.DependencyOnTerminal
			set = submitSet(t, alice, api.JobSet{Members: []api.SetMember{waiting}})
		}
		return nil
	}
	removed, err := p.CollectTmp(t.Context(), time.Now().Add(monthLater), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(set.Receipts) != 1 {
		t.Fatal("the pass reached no retirement")
	}
	for _, r := range removed {
		if r.Journal {
			t.Fatalf("the pass retired %s", r.OperationID)
		}
	}
	requireKept(t, filepath.Join(root, "jobs", ended.OperationID+".json"))
	p.treePass(t.Context())
	if s := observe(t, p, "alice", set.Receipts[0]); s.State == api.WorkStateFailed {
		t.Fatalf("the dependent failed: %+v", s)
	}
}
