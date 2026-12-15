package acceptanceprovider

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/openabstractions/abstraction-job/go/internal/personfolders"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

type collectingExecutor struct{ linkExecutor }

type collectionReaderFixture struct {
	collectingExecutor
	entered chan struct{}
	release chan struct{}
}

func (e collectionReaderFixture) ReadOperationResult(root string, r *job.Record, offset, maximum int64) ([]byte, int64, error) {
	close(e.entered)
	<-e.release
	return e.collectingExecutor.ReadOperationResult(root, r, offset, maximum)
}

func (collectingExecutor) ResultRetentionMs() int64 { return MinimumRetentionMs }
func (collectingExecutor) OperationTmpNames(r *job.Record) (string, string, error) {
	return "results/" + r.ID, "work/" + r.ID, nil
}
func (e collectingExecutor) PrepareLegacy(id, kind string, spec []byte, _ []string) ([]byte, []string, error) {
	work, err := e.Prepare(id, kind, spec)
	return work, nil, err
}

var collectionTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// collectionFixture is an operation in state whose complete result was
// delivered once by LinkResult and whose other name is gone again.
func collectionFixture(t *testing.T, state job.State) *linkFixture {
	t.Helper()
	f := unlinkedCollectionFixture(t, state)
	if state == job.StateComplete {
		if err := f.p.recordResultLinked(f.local.Scope, f.id); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// unlinkedCollectionFixture is an operation in state whose result LinkResult
// never gave another name.
func unlinkedCollectionFixture(t *testing.T, state job.State) *linkFixture {
	t.Helper()
	f := newLinkFixture(t, true)
	f.p.executor = collectingExecutor{f.p.executor.(linkExecutor)}
	editCollectionRecord(t, f, func(r *job.Record) {
		r.State, r.UpdatedAt = state, job.At(collectionTime)
	})
	if err := os.WriteFile(f.p.store.WorkPath(f.receipt.OperationID), []byte("partial fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	return f
}

func editCollectionRecord(t *testing.T, f *linkFixture, edit func(*job.Record)) {
	t.Helper()
	path := filepath.Join(f.p.root, "jobs", f.receipt.OperationID+".json")
	if err := cas.Change(path, func(raw []byte) ([]byte, error) {
		r, err := job.Decode(raw)
		if err != nil {
			return nil, err
		}
		edit(r)
		return r.Encode()
	}); err != nil {
		t.Fatal(err)
	}
}

func collectFixture(t *testing.T, f *linkFixture, age, grace time.Duration) []TmpRemoval {
	t.Helper()
	removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(age), grace)
	if err != nil {
		t.Fatal(err)
	}
	return removed
}

func requireKept(t *testing.T, name string) {
	t.Helper()
	if _, err := os.Lstat(name); err != nil {
		t.Fatal("expected retained name", err)
	}
}

func TestCollectTmpResultWaitsSumAndRecordsLoss(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	grace := 10 * 24 * time.Hour
	for _, age := range []time.Duration{grace, 24*time.Hour + grace - time.Millisecond} {
		if removed := collectFixture(t, f, age, grace); len(removed) != 0 {
			t.Fatal(removed)
		}
		requireKept(t, f.result)
	}
	if removed := collectFixture(t, f, 24*time.Hour+grace, grace); len(removed) != 1 || removed[0].Name != "results/"+f.receipt.OperationID {
		t.Fatal(removed)
	}
	if !f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("collection did not record result loss")
	}
	if removed := collectFixture(t, f, 24*time.Hour+grace, grace); len(removed) != 0 {
		t.Fatal("repeated removal", removed)
	}
	// Complete work is not an abandoned partial.
	requireKept(t, f.p.store.WorkPath(f.receipt.OperationID))
}

func TestCollectTmpLegacyOriginPreservesCanonicalLookingResult(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	path := f.p.requestPath(f.local.Scope, f.id)
	var retained journal
	if err := cas.Change(path, func(raw []byte) ([]byte, error) {
		if err := json.Unmarshal(raw, &retained); err != nil {
			return nil, err
		}
		retained.Origin = legacyMigrationOrigin
		retained.Subject, retained.SubjectOrigin, retained.SubjectEvidence = nil, "", ""
		return json.Marshal(retained)
	}); err != nil {
		t.Fatal(err)
	}
	// This fixture presents a migrated journal to a fresh index.
	f.p.unindexJournal(path, &retained)
	if err := f.p.indexJournal(path, &retained); err != nil {
		t.Fatal(err)
	}
	if removed := collectFixture(t, f, 100*24*time.Hour, time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
	requireKept(t, f.result)
}

// A result LinkResult gave a staged name stays, with no problem reported and
// no loss recorded, while that name exists, and goes once it is removed.
func TestCollectTmpLinkResultAliasHoldsUntilRemoved(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	alias := filepath.Join(personfolders.TempDir(t), "provider-model")
	if linked := f.link(t, f.local, alias); linked.Outcome != api.LinkOutcomeLinked {
		t.Fatal(linked)
	}
	if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour); err != nil || len(removed) != 0 {
		t.Fatal("aliased result was collected or reported", removed, err)
	}
	requireKept(t, f.result)
	if f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("an aliased result was recorded lost")
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if removed := collectFixture(t, f, 100*24*time.Hour, time.Hour); len(removed) != 1 {
		t.Fatal(removed)
	}
	if !f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("collection did not record result loss")
	}
}

// A complete result no caller ever linked stays at any age, with its
// journal and record: the model catalogue and the download archive queue
// name it by path, and its caller may read it later by identity.
func TestCollectTmpKeepsNeverLinkedResult(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(1000*24*time.Hour), time.Hour); err != nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	requireKept(t, f.result)
	requireKept(t, filepath.Join(f.p.root, "jobs", f.receipt.OperationID+".json"))
	if f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("a never-linked result was recorded lost")
	}
}

// A finished member of a group that has not committed reads as running,
// cannot be linked, and keeps its result at any age.
func TestCollectTmpKeepsOpenGroupMemberResult(t *testing.T) {
	f := newLinkFixture(t, false)
	f.p.executor = collectingExecutor{f.p.executor.(linkExecutor)}
	set := api.JobSet{Group: true, Members: []api.SetMember{member(f.p, "g1", `{"file":"g1"}`), member(f.p, "g2", `{"file":"g2"}`)}}
	v := submitSet(t, f.p.BindBinding(f.local), set)
	done := v.Receipts[0]
	result := filepath.Join(f.p.root, "results", done.OperationID)
	if err := os.MkdirAll(filepath.Dir(result), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(result, []byte("finished member"), 0600); err != nil {
		t.Fatal(err)
	}
	finish(t, f.p, done.OperationID, job.StateComplete)
	f.p.treePass(context.Background())
	if s := observe(t, f.p, f.local.Scope, done); s.State != api.WorkStateRunning {
		t.Fatalf("an open group's member is visible: %+v", s)
	}
	linked, err := f.p.BindOperationsBinding(f.local).LinkResult(done.Identity, filepath.Join(personfolders.TempDir(t), "member"))
	if err != nil || linked.Outcome != api.LinkOutcomeNotReady {
		t.Fatal(linked, err)
	}
	// Even a name made beside the provider gives an open group's member no
	// mark, so the result stays after that name is gone.
	alias := filepath.Join(personfolders.TempDir(t), "member-alias")
	if err := os.Link(result, alias); err != nil {
		t.Skip("hard-link fixture unavailable", err)
	}
	if removed, err := f.p.CollectTmp(context.Background(), time.Now().Add(1000*24*time.Hour), time.Hour); err != nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if removed, err := f.p.CollectTmp(context.Background(), time.Now().Add(1000*24*time.Hour), time.Hour); err != nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	requireKept(t, result)
}

// A result linked before LinkResult recorded marks has another name and no
// mark. A pass records the mark, keeps the result while that name exists,
// and a later pass frees it once the name is gone.
func TestCollectTmpMarksResultLinkedBeforeTheMark(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	alias := filepath.Join(personfolders.TempDir(t), "staged-before-the-mark")
	if err := os.Link(f.result, alias); err != nil {
		t.Skip("hard-link fixture unavailable", err)
	}
	if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour); err != nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	requireKept(t, f.result)
	if j, _, err := f.p.readJournal(f.local.Scope, f.id); err != nil || j == nil || !j.ResultLinked || j.ResultLost {
		t.Fatalf("the pass did not record the earlier link: %+v %v", j, err)
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if removed := collectFixture(t, f, 100*24*time.Hour, time.Hour); len(removed) != 1 {
		t.Fatal(removed)
	}
}

// A never-linked result whose names cannot be counted stays unmarked and
// kept at any age; the pass reports the count it could not read.
func TestCollectTmpUnreadableUnmarkedResultIsKept(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	prior := tmpLinkCount
	tmpLinkCount = func(fileid.FileID) int { return 0 }
	defer func() { tmpLinkCount = prior }()
	if removed, _ := f.p.CollectTmp(context.Background(), collectionTime.Add(1000*24*time.Hour), time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
	requireKept(t, f.result)
	if j, _, err := f.p.readJournal(f.local.Scope, f.id); err != nil || j == nil || j.ResultLinked || j.ResultLost {
		t.Fatalf("an unread count changed the journal: %+v %v", j, err)
	}
}

// A refused link leaves no mark, and its result stays.
func TestCollectTmpRefusedLinkLeavesResult(t *testing.T) {
	f := unlinkedCollectionFixture(t, job.StateComplete)
	taken := filepath.Join(personfolders.TempDir(t), "provider-model")
	if err := os.WriteFile(taken, []byte("caller file"), 0600); err != nil {
		t.Fatal(err)
	}
	if linked := f.link(t, f.local, taken); linked.Outcome != api.LinkOutcomeExists {
		t.Fatal(linked)
	}
	if removed := collectFixture(t, f, 1000*24*time.Hour, time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
	requireKept(t, f.result)
	requireKept(t, taken)
}

func TestCollectTmpUnfinishedPartialSurvivesAnyLeaseAge(t *testing.T) {
	for _, state := range []job.State{job.StatePending, job.StateRunning, job.StateTransferred} {
		for _, pause := range []bool{false, true} {
			t.Run(string(state)+map[bool]string{true: "-paused"}[pause], func(t *testing.T) {
				f := collectionFixture(t, state)
				editCollectionRecord(t, f, func(r *job.Record) {
					r.Lease.ExpiresAt = job.At(collectionTime.Add(-time.Hour))
					if pause {
						r.Intent = &job.Intent{Want: job.WantPause}
					}
				})
				if removed := collectFixture(t, f, 100*24*time.Hour, 24*time.Hour); len(removed) != 0 {
					t.Fatal(removed)
				}
				requireKept(t, f.p.store.WorkPath(f.receipt.OperationID))
			})
		}
	}
}

func TestCollectTmpFailedAndCancelledPartialGrace(t *testing.T) {
	for _, state := range []job.State{job.StateFailed, job.StateCancelled} {
		t.Run(string(state), func(t *testing.T) {
			f := collectionFixture(t, state)
			if removed := collectFixture(t, f, 24*time.Hour-time.Millisecond, 24*time.Hour); len(removed) != 0 {
				t.Fatal(removed)
			}
			requireKept(t, f.p.store.WorkPath(f.receipt.OperationID))
			if removed := collectFixture(t, f, 24*time.Hour, 24*time.Hour); len(removed) != 1 {
				t.Fatal(removed)
			}
			requireKept(t, f.result)
		})
	}
}

func TestCollectTmpKeepsMissingOrContradictoryEvidenceAndStrays(t *testing.T) {
	for _, mode := range []string{"missing-journal", "unreadable-journal", "record-mismatch", "future-time", "missing-time"} {
		t.Run(mode, func(t *testing.T) {
			f := collectionFixture(t, job.StateComplete)
			path := f.p.requestPath(f.local.Scope, f.id)
			switch mode {
			case "missing-journal":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "unreadable-journal":
				if err := os.WriteFile(path, []byte("not JSON"), 0600); err != nil {
					t.Fatal(err)
				}
			case "record-mismatch":
				editCollectionRecord(t, f, func(r *job.Record) { r.Spec = []byte(`{"different":true}`) })
			case "future-time":
				editCollectionRecord(t, f, func(r *job.Record) { r.UpdatedAt = job.At(collectionTime.Add(200 * 24 * time.Hour)) })
			case "missing-time":
				editCollectionRecord(t, f, func(r *job.Record) { r.UpdatedAt = job.Timestamp{} })
			}
			stray := filepath.Join(f.p.root, "results", "stray")
			if err := os.WriteFile(stray, []byte("unindexed fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour); err == nil || len(removed) != 0 {
				t.Fatal(removed, err)
			}
			requireKept(t, f.result)
			requireKept(t, stray)
		})
	}
}

func TestCollectTmpKeepsDirectoriesAndLinkedNames(t *testing.T) {
	for _, mode := range []string{"directory", "leaf-symlink", "parent-symlink"} {
		t.Run(mode, func(t *testing.T) {
			f := collectionFixture(t, job.StateComplete)
			outside := filepath.Join(personfolders.TempDir(t), f.receipt.OperationID)
			if err := os.WriteFile(outside, []byte("caller fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			if mode == "parent-symlink" {
				parent := filepath.Dir(f.result)
				if err := os.Rename(parent, parent+"-kept"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Dir(outside), parent); err != nil {
					t.Skip("symlink fixture unavailable", err)
				}
			} else {
				if err := os.Remove(f.result); err != nil {
					t.Fatal(err)
				}
				if mode == "directory" {
					if err := os.Mkdir(f.result, 0700); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Symlink(outside, f.result); err != nil {
					t.Skip("symlink fixture unavailable", err)
				}
			}
			if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour); err == nil || len(removed) != 0 {
				t.Fatal(removed, err)
			}
			requireKept(t, f.result)
			requireKept(t, outside)
		})
	}
}

func TestCollectTmpUnknownLinkCountKeepsResult(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	prior := tmpLinkCount
	tmpLinkCount = func(fileid.FileID) int { return 0 }
	defer func() { tmpLinkCount = prior }()
	if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour); err == nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	requireKept(t, f.result)
}

func TestCollectTmpOpenHandleAndInterruptedLossRecording(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	if runtime.GOOS == "windows" {
		held, err := os.Open(f.result)
		if err != nil {
			t.Fatal(err)
		}
		removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour)
		held.Close()
		if err == nil || len(removed) != 0 {
			t.Fatal("open handle was not retained", removed, err)
		}
		requireKept(t, f.result)
	}
	// An interruption after unlink and before ResultLost is recovered from
	// absence, using the still-retained journal rather than a new ledger.
	if err := os.Remove(f.result); err != nil {
		t.Fatal(err)
	}
	if removed := collectFixture(t, f, 100*24*time.Hour, time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
	if !f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("missing result loss not recorded")
	}
	if removed := collectFixture(t, f, 100*24*time.Hour, time.Hour); len(removed) != 0 {
		t.Fatal(removed)
	}
}

func TestCollectTmpRejectsInvalidPolicyAndAbsentNamer(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	if _, err := f.p.CollectTmp(context.Background(), collectionTime, 0); err == nil {
		t.Fatal("zero accepted")
	}
	f.p.executor = f.p.executor.(collectingExecutor).linkExecutor
	if removed, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour); err != nil || len(removed) != 0 {
		t.Fatal(removed, err)
	}
	requireKept(t, f.result)
	if _, err := f.p.tmpCandidate("unknown", collectionTime, time.Hour, false); err == nil {
		t.Fatal("missing journal silently admitted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.p.executor = collectingExecutor{f.p.executor.(linkExecutor)}
	if _, err := f.p.CollectTmp(ctx, collectionTime, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCollectTmpWaitsForReadResult(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	e := collectionReaderFixture{collectingExecutor: f.p.executor.(collectingExecutor), entered: make(chan struct{}), release: make(chan struct{})}
	f.p.executor = e
	read := make(chan api.ResultRead, 1)
	go func() {
		answer, _ := f.p.BindOperations(f.local.Scope).ReadResult(f.id, 0, MaxResultBytes)
		read <- answer
	}()
	<-e.entered
	collected := make(chan error, 1)
	go func() {
		_, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour)
		collected <- err
	}()
	select {
	case err := <-collected:
		close(e.release)
		<-read
		t.Fatal("collection passed an active result read", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(e.release)
	if answer := <-read; answer.Outcome != api.ResultOutcomeData {
		t.Fatal(answer)
	}
	if err := <-collected; err != nil {
		t.Fatal(err)
	}
}

func TestCollectTmpWaitsForLinkResultAndRechecksAlias(t *testing.T) {
	f := collectionFixture(t, job.StateComplete)
	entered, release := make(chan struct{}), make(chan struct{})
	original := linkFile
	linkFile = func(source string, parent *heldLinkParent, leaf string) error {
		close(entered)
		<-release
		return original(source, parent, leaf)
	}
	defer func() { linkFile = original }()
	destination := filepath.Join(personfolders.TempDir(t), "provider-model")
	linked := make(chan api.ResultLink, 1)
	go func() {
		answer, _ := f.p.BindOperationsBinding(f.local).LinkResult(f.id, destination)
		linked <- answer
	}()
	<-entered
	collected := make(chan error, 1)
	go func() {
		_, err := f.p.CollectTmp(context.Background(), collectionTime.Add(100*24*time.Hour), time.Hour)
		collected <- err
	}()
	select {
	case err := <-collected:
		close(release)
		<-linked
		t.Fatal("collection passed an active link", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if answer := <-linked; answer.Outcome != api.LinkOutcomeLinked {
		t.Fatal(answer)
	}
	if err := <-collected; err != nil {
		t.Fatal(err)
	}
	requireKept(t, f.result)
	if f.p.resultLost(f.local.Scope, f.id) {
		t.Fatal("collection did not recheck the new alias")
	}
}
