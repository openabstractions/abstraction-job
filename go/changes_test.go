package job

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// announced reports whether c holds a signal right now, without waiting.
func announced(c *StoreChanges) bool {
	select {
	case <-c.Changes():
		return true
	default:
		return false
	}
}

// A write in this process signals the store's subscribers before it returns,
// through any FileStore on the same root: no timer and no folder event is
// involved.
func TestStoreWriteAnnouncesItselfInProcess(t *testing.T) {
	s := openStore(t)
	other, err := NewFileStore(s.Root() + string(filepath.Separator))
	if err != nil {
		t.Fatal(err)
	}
	changes := s.WatchChanges()
	defer changes.Close()
	if announced(changes) {
		t.Fatal("a signal before any write")
	}
	id := submitOne(t, other)
	if !announced(changes) {
		t.Fatal("Submit through another FileStore on the root did not announce itself")
	}
	if _, err := s.SetIntent(id, WantPause, "test"); err != nil {
		t.Fatal(err)
	}
	if !announced(changes) {
		t.Fatal("SetIntent did not announce itself")
	}

	sub := Watch(s, "test")
	defer sub.Close()
	nextNotice(t, sub)
	woke := make(chan Notice, 1)
	go func() {
		n, err := sub.Next(t.Context())
		if err == nil {
			woke <- n
		}
	}()
	second := submitOne(t, s)
	select {
	case n := <-woke:
		if len(n.Records) != 2 || n.Records[1].ID != second {
			t.Fatalf("woke with %+v, want the new job", n)
		}
	case <-t.Context().Done():
		t.Fatal("the write did not wake the watch")
	}
}

// A record another writer puts in the folder, bypassing every FileStore here,
// reaches the store's events through the folder notification.
func TestAnotherWritersRecordIsSeenThroughTheFolder(t *testing.T) {
	s := openStore(t)
	sub := Watch(s, "test")
	defer sub.Close()
	nextNotice(t, sub)
	if m := sub.(*changeWatch).Mechanism(); m != watch.DirsDeclared() && watch.DirsDeclared() != watch.None {
		t.Fatalf("mechanism %s, want %s", m, watch.DirsDeclared())
	}
	changes := requireNativeJobChanges(t, s)

	r := Record{ID: NewID(), Kind: "test", State: StatePending, Spec: []byte(`{"what":"elsewhere"}`)}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := cas.Write(filepath.Join(s.Root(), "jobs", r.ID+".json"), nil, b); err != nil {
		t.Fatal(err)
	}
	awaitJobChange(t, changes)
	for {
		n, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal("another writer's record was not seen:", err)
		}
		if len(n.Records) == 1 && n.Records[0].ID == r.ID {
			return
		}
	}
}

func requireNativeJobChanges(t *testing.T, s *FileStore) *StoreChanges {
	t.Helper()
	if watch.DirsDeclared() == watch.None {
		t.Skip("platform has no native directory notifications")
	}
	changes := s.WatchChanges()
	t.Cleanup(func() { _ = changes.Close() })
	if got := changes.Mechanism(); got != watch.Native {
		t.Fatalf("the local Job directory uses %s, want native", got)
	}
	return changes
}

func awaitJobChange(t *testing.T, c *StoreChanges) {
	t.Helper()
	select {
	case _, open := <-c.Changes():
		if !open {
			t.Fatal("Job change events closed")
		}
	case <-t.Context().Done():
		t.Fatal("the Job change did not arrive")
	}
}

func TestNativeStoreHubStaysIdle(t *testing.T) {
	s := openStore(t)
	id := submitOne(t, s)

	var lists atomic.Int64
	priorNow := listNow
	listNow = func() time.Time { lists.Add(1); return priorNow() }
	t.Cleanup(func() { listNow = priorNow })

	sub := Watch(s, "test")
	defer sub.Close()
	changes := requireNativeJobChanges(t, s)
	select {
	case records := <-sub.Changes():
		if len(records) != 1 || records[0].ID != id {
			t.Fatalf("first native channel snapshot missed %s: %v", id, records)
		}
	case <-t.Context().Done():
		t.Fatal("the native Job watch did not deliver the first requested snapshot")
	}
	initial := lists.Load()
	if initial != 2 {
		t.Fatalf("constructor and first requested observation used %d Lists, want two", initial)
	}
	// Observe the ruled three-minute interval and a one-second margin
	// across the third former safety signal.
	const nativeQuietWindow = 3*time.Minute + time.Second
	quiet := time.NewTimer(nativeQuietWindow)
	defer quiet.Stop()
	select {
	case <-changes.Changes():
		t.Fatal("the native Job hub signalled without a write")
	case <-t.Context().Done():
		t.Fatal("test deadline elapsed before the healthy observation ended")
	case <-quiet.C:
	}
	if got := lists.Load(); got != initial {
		t.Fatalf("idle native Job watch ran %d extra Lists", got-initial)
	}
}

func endJobFolderWatch(t *testing.T, s *FileStore, changes *StoreChanges) string {
	t.Helper()
	dir := filepath.Join(s.Root(), "jobs")
	if err := os.Rename(dir, filepath.Join(s.Root(), "retired-jobs")); err != nil {
		t.Fatal(err)
	}
	awaitJobChange(t, changes)
	if got := changes.Mechanism(); got != watch.None {
		t.Fatalf("absent record folder is reported as %s, want none", got)
	}
	if announced(changes) {
		t.Fatal("one root loss announced more than once")
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestStoreReadRearmsAfterRootReplacement(t *testing.T) {
	s := openStore(t)
	changes := requireNativeJobChanges(t, s)
	dir := endJobFolderWatch(t, s, changes)
	if records, err := s.List(); err != nil || len(records) != 0 {
		t.Fatalf("read restored root: %v (%v)", records, err)
	}
	if got := changes.Mechanism(); got != watch.Native {
		t.Fatalf("FileStore read did not rearm the root: %s", got)
	}
	sub := Watch(s, "test")
	defer sub.Close()
	snapshots := sub.Changes()
	select {
	case initial := <-snapshots:
		if len(initial) != 0 {
			t.Fatalf("rearmed empty root reported %v", initial)
		}
	case <-t.Context().Done():
		t.Fatal("the rearmed watcher did not publish its initial snapshot")
	}
	r := Record{ID: NewID(), Kind: "test", State: StatePending, Spec: []byte(`{}`)}
	wire, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := cas.Write(filepath.Join(dir, r.ID+".json"), nil, wire); err != nil {
		t.Fatal(err)
	}
	awaitJobChange(t, changes)
	select {
	case records := <-snapshots:
		if len(records) != 1 || records[0].ID != r.ID {
			t.Fatalf("write through rearmed native root: %v", records)
		}
	case <-t.Context().Done():
		t.Fatal("the rearmed watcher did not publish the external write")
	}
	// The folder wake and the watcher's confirmed observation may coalesce.
	// After both, a caller reading the same record never republishes it.
	_ = announced(changes)
	if records, err := s.List(); err != nil || len(records) != 1 || records[0].ID != r.ID {
		t.Fatalf("write through rearmed native root: %v (%v)", records, err)
	}
	if announced(changes) {
		t.Fatal("reading the delivered native notification produced feedback")
	}
}

func TestStoreReadRecoversUnannouncedRecordChange(t *testing.T) {
	s := openStore(t)
	reader, err := NewFileStore(s.Root() + string(filepath.Separator))
	if err != nil {
		t.Fatal(err)
	}
	id := submitOne(t, s)
	if _, err := s.SetIntent(id, WantPause, "aa"); err != nil {
		t.Fatal(err)
	}
	settle(t, s)
	path := filepath.Join(s.Root(), "jobs", id+".json")
	oldInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	changes := requireNativeJobChanges(t, s)
	before, err := s.List()
	if err != nil || len(before) != 1 || before[0].Wants() != WantPause {
		t.Fatalf("first settled List: %v (%v)", before, err)
	}
	dir := endJobFolderWatch(t, s, changes)
	replaced := before[0].clone()
	replaced.Intent.Want, replaced.Intent.By = WantCancel, "a"
	data, err := replaced.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(data)) != oldInfo.Size() || fingerprint(before) != fingerprint([]*Record{replaced}) {
		t.Fatal("fixture changed the cached size or visible Job fingerprint")
	}
	path = filepath.Join(dir, id+".json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, oldInfo.ModTime(), oldInfo.ModTime()); err != nil {
		t.Fatal(err)
	}
	if announced(changes) {
		t.Fatal("closed root received a notification")
	}
	if record, err := reader.Load(id); err != nil || record.Wants() != WantCancel {
		t.Fatalf("the direct read missed the unannounced intent: %v (%v)", record, err)
	}
	if !announced(changes) {
		t.Fatal("the direct read missed the private intent invalidation")
	}
	if records, err := s.List(); err != nil || len(records) != 1 || records[0].Wants() != WantCancel {
		t.Fatalf("the new root reused the old settled cache: %v (%v)", records, err)
	}
	if announced(changes) {
		t.Fatal("the same observed intent announced again")
	}
}

// Deliver no native notifications while keeping the real FileStore, cache
// and hub intact. This recreates a lost edge in an unchanged directory.
func jobChangesWithLostNativeDelivery(t *testing.T, s *FileStore) *StoreChanges {
	t.Helper()
	key := s.changesKey()
	h := &changeHub{key: key, dir: filepath.Join(s.Root(), "jobs"), mechanism: watch.Native,
		listeners: map[*StoreChanges]struct{}{}, observed: map[string]observedRecord{},
		armed: make(chan struct{}), quit: make(chan struct{}), done: make(chan struct{})}
	close(h.armed)
	close(h.done)
	hubs.mu.Lock()
	if hubs.byRoot == nil {
		hubs.byRoot = map[string]*changeHub{}
	}
	if hubs.byRoot[key] != nil {
		hubs.mu.Unlock()
		t.Fatal("fixture Job root is already watched")
	}
	hubs.byRoot[key] = h
	hubs.mu.Unlock()
	changes := s.WatchChanges()
	t.Cleanup(func() { _ = changes.Close() })
	return changes
}

func TestStoreLoadAnnouncesMissedDeletionOnce(t *testing.T) {
	s := openStore(t)
	id := submitOne(t, s)
	settle(t, s)
	changes := jobChangesWithLostNativeDelivery(t, s)
	if records, err := s.List(); err != nil || len(records) != 1 {
		t.Fatalf("seed known record: %v (%v)", records, err)
	}
	path := filepath.Join(s.Root(), "jobs", id+".json")
	if err := os.WriteFile(path, []byte(`{"broken"`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(id); err == nil || errors.Is(err, ErrNotFound) || announced(changes) {
		t.Fatalf("an undecodable record was published as a deletion: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(id); !errors.Is(err, ErrNotFound) || !announced(changes) {
		t.Fatalf("confirmed deletion did not invalidate the watched record: %v", err)
	}
	if _, err := s.Load(id); !errors.Is(err, ErrNotFound) || announced(changes) {
		t.Fatalf("the same deletion announced twice: %v", err)
	}
}

func TestStoreReadsRecoverSilentSameInodeRewrite(t *testing.T) {
	for _, caller := range []string{"load", "list", "next"} {
		t.Run(caller, func(t *testing.T) {
			s := openStore(t)
			id, err := s.Submit(Record{Kind: "test", Spec: []byte(`{}`), Progress: Progress{Done: 1, Total: 9}})
			if err != nil {
				t.Fatal(err)
			}
			settle(t, s)
			changes := jobChangesWithLostNativeDelivery(t, s)
			before, err := s.List()
			if err != nil || len(before) != 1 || before[0].ID != id {
				t.Fatalf("first record: %+v (%v)", before, err)
			}
			path := filepath.Join(s.Root(), "jobs", id+".json")
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}

			// A notice for a different record was already delivered.
			// It supplies no evidence about this observation.
			changes.hub.announce()
			awaitJobChange(t, changes)
			var sub Subscription
			if caller == "next" {
				sub = Watch(s, "test")
				defer sub.Close()
				nextNotice(t, sub)
			}
			replacement := before[0].clone()
			replacement.Progress.Done, replacement.Progress.Total = 2, 8
			data, err := replacement.Encode()
			if err != nil {
				t.Fatal(err)
			}
			if int64(len(data)) != info.Size() {
				t.Fatalf("fixture changed the encoded size from %d to %d", info.Size(), len(data))
			}
			// Identity's held FileStamp fixture uses 100 ms to cross
			// the metadata change-time tick with margin.
			const metadataChangeTick = 100 * time.Millisecond
			time.Sleep(metadataChangeTick)
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
			if after, err := os.Stat(path); err != nil || !os.SameFile(info, after) || !info.ModTime().Equal(after.ModTime()) {
				t.Fatalf("rewrite replaced the file or changed its modification time: %v (%v)", after, err)
			}
			if announced(changes) {
				t.Fatal("fixture unexpectedly delivered a native notification")
			}
			var records []*Record
			switch caller {
			case "load":
				var record *Record
				record, err = s.Load(id)
				if err == nil {
					records = []*Record{record}
				}
			case "list":
				records, err = s.List()
			case "next":
				var notice Notice
				notice, err = sub.Next(t.Context())
				records = notice.Records
			}
			if err != nil || len(records) != 1 || records[0].Progress.Done != 2 || records[0].Progress.Total != 8 {
				t.Fatalf("explicit read missed the silent same-inode rewrite: %+v (%v)", records, err)
			}
			if !announced(changes) || announced(changes) {
				t.Fatal("the caller read did not publish exactly one new observation")
			}
		})
	}
}

func updateJobFixtureProgress(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	record, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	record.Progress.Done, record.Progress.Total = 1, 9
	data, err = record.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestStorePartialListAnnouncesReadableChangeOnce(t *testing.T) {
	s := openStore(t)
	readable, unreadable := submitOne(t, s), submitOne(t, s)
	changes := jobChangesWithLostNativeDelivery(t, s)
	if records, err := s.List(); err != nil || len(records) != 2 {
		t.Fatalf("seed known records: %v (%v)", records, err)
	}
	dir := filepath.Join(s.Root(), "jobs")
	bad := filepath.Join(dir, unreadable+".json")
	original, err := os.ReadFile(bad)
	if err != nil {
		t.Fatal(err)
	}
	updateJobFixtureProgress(t, filepath.Join(dir, readable+".json"))
	if err := os.WriteFile(bad, []byte(`{"broken"`), 0o600); err != nil {
		t.Fatal(err)
	}
	assertPartial := func() {
		t.Helper()
		records, err := s.List()
		var unread *ErrUnreadable
		if !errors.As(err, &unread) || len(unread.IDs) != 1 || unread.IDs[0] != unreadable ||
			len(records) != 1 || records[0].ID != readable || records[0].Progress.Done != 1 {
			t.Fatalf("List lost the readable change or failed to report the unreadable record: %v (%v)", records, err)
		}
	}
	assertPartial()
	if !announced(changes) {
		t.Fatal("the readable change was hidden by an unrelated unreadable record")
	}
	assertPartial()
	if announced(changes) {
		t.Fatal("the same partial observation signalled again")
	}
	if err := os.WriteFile(bad, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if records, err := s.List(); err != nil || len(records) != 2 || announced(changes) {
		t.Fatalf("restoring the unchanged record revealed a fabricated removal: %v (%v)", records, err)
	}
}

func TestStorePartialDirectoryMembershipAnnouncesAdditionAndRemoval(t *testing.T) {
	s := openStore(t)
	good, unreadable := submitOne(t, s), submitOne(t, s)
	dir := filepath.Join(s.Root(), "jobs")
	if err := os.WriteFile(filepath.Join(dir, unreadable+".json"), []byte(`{"broken"`), 0o600); err != nil {
		t.Fatal(err)
	}
	changes := jobChangesWithLostNativeDelivery(t, s)
	assertMembers := func(want ...string) {
		t.Helper()
		records, err := s.List()
		var unread *ErrUnreadable
		if !errors.As(err, &unread) || len(unread.IDs) != 1 || unread.IDs[0] != unreadable || len(records) != len(want) {
			t.Fatalf("read known members alongside one unreadable member: %v (%v)", records, err)
		}
		for _, id := range want {
			found := false
			for _, r := range records {
				found = found || r.ID == id
			}
			if !found {
				t.Fatalf("the partial read missed %s", id)
			}
		}
	}
	assertMembers(good)
	if announced(changes) {
		t.Fatal("the first partial directory baseline announced as a change")
	}
	added := Record{ID: NewID(), Kind: "test", State: StatePending, Spec: []byte(`{}`)}
	wire, err := added.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := cas.Write(filepath.Join(dir, added.ID+".json"), nil, wire); err != nil {
		t.Fatal(err)
	}
	assertMembers(good, added.ID)
	if !announced(changes) || announced(changes) {
		t.Fatal("the new directory member must announce once despite the unreadable record")
	}
	if err := os.Remove(filepath.Join(dir, good+".json")); err != nil {
		t.Fatal(err)
	}
	assertMembers(added.ID)
	if !announced(changes) || announced(changes) {
		t.Fatal("the removed directory member must announce once despite the unreadable record")
	}
}

func TestFreshJobWatchAnnouncesMissedChangeToExistingSubscriber(t *testing.T) {
	s := openStore(t)
	id := submitOne(t, s)
	changes := jobChangesWithLostNativeDelivery(t, s)
	if records, err := s.List(); err != nil || len(records) != 1 || records[0].Progress.Done != 0 {
		t.Fatalf("seed known record: %v (%v)", records, err)
	}
	updateJobFixtureProgress(t, filepath.Join(s.Root(), "jobs", id+".json"))
	if announced(changes) {
		t.Fatal("fixture unexpectedly delivered a native notification")
	}
	fresh := Watch(s, "test").(*changeWatch)
	defer fresh.Close()
	if records := fresh.Records(); len(records) != 1 || records[0].Progress.Done != 1 {
		t.Fatalf("fresh Watch did not read the changed record: %v", records)
	}
	if !announced(changes) || announced(changes) || announced(fresh.changes) {
		t.Fatal("the initial read must tell the existing subscriber once without waking itself")
	}
	if records, err := s.List(); err != nil || len(records) != 1 || announced(changes) {
		t.Fatalf("the already announced record changed again: %v (%v)", records, err)
	}
}

func TestJobWatchSharesLateObservationWithPeer(t *testing.T) {
	s := openStore(t)
	id := submitOne(t, s)
	peer := jobChangesWithLostNativeDelivery(t, s)
	sub := Watch(s, "test").(*changeWatch)
	defer sub.Close()
	priorNow := listNow
	var reads atomic.Int64
	started := make(chan struct{}, 1)
	listNow = func() time.Time {
		reads.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		return priorNow()
	}
	t.Cleanup(func() { listNow = priorNow })

	// The peer handles the first notice before the watcher can begin.
	sub.posting.Lock()
	held := true
	defer func() {
		if held {
			sub.posting.Unlock()
		}
	}()
	peer.hub.announce()
	awaitJobChange(t, peer)
	if records, err := s.List(); err != nil || len(records) != 1 || records[0].Progress.Done != 0 {
		t.Fatalf("peer did not read the previous state: %v (%v)", records, err)
	}
	<-started
	updateJobFixtureProgress(t, filepath.Join(s.Root(), "jobs", id+".json"))
	if announced(peer) {
		t.Fatal("fixture unexpectedly delivered a native notification")
	}
	before := reads.Load()
	held = false
	sub.posting.Unlock()
	select {
	case <-started:
	case <-t.Context().Done():
		t.Fatal("the watcher did not process its original wake")
	}

	sub.posting.Lock()
	records := sub.Records()
	sub.posting.Unlock()
	if len(records) != 1 || records[0].Progress.Done != 1 || !announced(peer) || announced(peer) {
		t.Fatalf("late observation was lost or replayed: %v", records)
	}
	_ = sub.Close()
	if got := reads.Load() - before; got != 1 {
		t.Fatalf("one late observation consumed %d watcher reads", got)
	}
}

func TestStoreWithoutAnnouncementsStaysParked(t *testing.T) {
	resident := NewMemoryStore()
	id := submitOne(t, resident)
	changes := WatchChanges(struct{ Store }{resident})
	defer changes.Close()
	if changes.Mechanism() != watch.None {
		t.Fatal("mechanism", changes.Mechanism())
	}
	// Observe the former 750 ms poll interval with a 250 ms margin.
	const unannouncedQuietWindow = time.Second
	quiet := time.NewTimer(unannouncedQuietWindow)
	defer quiet.Stop()
	select {
	case <-changes.Changes():
		t.Fatal("a store without announcements did work while parked")
	case <-t.Context().Done():
		t.Fatal("test deadline elapsed before the quiet observation ended")
	case <-quiet.C:
	}
	if _, err := changes.Load(id); err != nil || !announced(changes) {
		t.Fatalf("explicit read did not signal the scoped watcher: %v", err)
	}
	direct := resident.WatchChanges()
	defer direct.Close()
	if _, err := resident.SetIntent(id, WantPause, "test"); err != nil || !announced(direct) {
		t.Fatalf("in-memory store failed to announce its write: %v", err)
	}
}
