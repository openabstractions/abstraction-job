package acceptanceprovider

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// openExecuting opens root with the test executor, as the service does.
func openExecuting(t *testing.T, root string) (*Provider, error) {
	t.Helper()
	return OpenWithExecutor(root, "logical-owner", testExecutor{profile: "test-v1", prefix: "private/"})
}

// setAsideAs moves a journal into the unreadable folder under the name an
// earlier start would have given it at stamp.
func setAsideAs(t *testing.T, root, path, stamp string) string {
	t.Helper()
	folder := filepath.Join(root, "acceptance", "requests", unreadableFolder)
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(folder, strings.TrimSuffix(filepath.Base(path), ".json")+"-"+stamp+".json")
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	return moved
}

// A read error on a sound journal's operation record during the start leaves
// the journal live in place, and the same key answers the original job. A
// journal an earlier start moved aside refuses new work under its key until
// a start finds it usable and puts it back.
func TestTransientReadErrorKeepsJournalLive(t *testing.T) {
	root := t.TempDir()
	p, err := openExecuting(t, root)
	if err != nil {
		t.Fatal(err)
	}
	s := submission(p, "live")
	op := accept(t, p.Bind("alice"), s).OperationID
	path := p.requestPath("alice", s.Identity)
	unreadable := filepath.Join(p.requests(), unreadableFolder)
	record := filepath.Join(root, "jobs", op+".json")

	release := holdJournalUnreadable(t, record)
	captureLog(t)
	p, err = openExecuting(t, root)
	release()
	if err != nil {
		t.Fatalf("start with an unreadable operation record: %v", err)
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("sound journal left its place on a read error: %v", err)
	}
	if entries, _ := os.ReadDir(unreadable); len(entries) != 0 {
		t.Fatalf("sound journal quarantined on a read error: %v", entries)
	}
	v, err := p.Bind("alice").Submit(s)
	if err != nil || v.Receipt == nil || v.Receipt.OperationID != op {
		t.Fatalf("same key after a read error: %+v %v, want %s", v, err, op)
	}
	if _, err := p.executorStore(context.Background()).Claim(op, "worker", time.Minute); err != nil {
		t.Fatalf("journaled work held after a read error: %v", err)
	}
	if n := jobs(t, root); n != 1 {
		t.Fatalf("want 1 operation, got %d", n)
	}

	// An earlier release moved this journal aside on such an error. A start
	// that still cannot read the operation record keeps it set aside, and its
	// key refuses new work.
	moved := setAsideAs(t, root, path, "20261211T000000.000000000Z")
	release = holdJournalUnreadable(t, record)
	p, err = openExecuting(t, root)
	release()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(moved); err != nil {
		t.Fatalf("journal put back while its operation record was unreadable: %v", err)
	}
	v, err = p.Bind("alice").Submit(s)
	if err != nil || v.Outcome.String() != "unknown" || v.Receipt != nil {
		t.Fatalf("set-aside key admitted new work: %+v %v", v, err)
	}
	if n := jobs(t, root); n != 1 {
		t.Fatalf("set-aside key created an operation: %d", n)
	}

	// The next start reads the unreadable folder again and puts it back.
	p, err = openExecuting(t, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(moved); !os.IsNotExist(err) {
		t.Fatalf("start left a sound journal set aside: %v", err)
	}
	v, err = p.Bind("alice").Submit(s)
	if err != nil || v.Receipt == nil || v.Receipt.OperationID != op {
		t.Fatalf("same key after repair: %+v %v, want %s", v, err, op)
	}
	if _, err := p.executorStore(context.Background()).Claim(op, "worker", time.Minute); err != nil {
		t.Fatalf("repaired work held: %v", err)
	}
}

// Two set-aside journals for one request path: an older prepared one whose
// operation was never created, and a newer one whose operation ran. The start
// puts neither back, says so once, and the key refuses new work, so the
// request never runs a second time.
func TestTwoSetAsideJournalsForOneKeyStaySetAside(t *testing.T) {
	root := t.TempDir()
	p, err := openExecuting(t, root)
	if err != nil {
		t.Fatal(err)
	}
	s := submission(p, "twice")
	ran := accept(t, p.Bind("alice"), s).OperationID
	path := p.requestPath("alice", s.Identity)
	newer := setAsideAs(t, root, path, "20261211T000002.000000000Z")
	older, err := os.ReadFile(newer)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, older, 0o600); err != nil {
		t.Fatal(err)
	}
	never := job.NewID()
	work, err := p.executor.Prepare(never, "download", s.Spec)
	if err != nil {
		t.Fatal(err)
	}
	rewriteJournal(t, path, func(doc map[string]any) {
		doc["Phase"] = "prepared"
		doc["Receipt"].(map[string]any)["OperationId"] = never
		doc["WorkSpec"] = base64.StdEncoding.EncodeToString(work)
	})
	oldest := setAsideAs(t, root, path, "20261211T000001.000000000Z")

	lines := captureLog(t)
	p, err = openExecuting(t, root)
	if err != nil {
		t.Fatal(err)
	}
	for _, moved := range []string{oldest, newer} {
		if _, err := os.Lstat(moved); err != nil {
			t.Fatalf("a set-aside journal for a contested key moved: %v", err)
		}
	}
	if named := linesNaming(lines.lines(), path); len(named) != 1 || !strings.Contains(named[0], "none is moved back") {
		t.Fatalf("want one log line naming %s, got %q", path, named)
	}
	v, err := p.Bind("alice").Submit(s)
	if err != nil || v.Outcome.String() != "unknown" || v.Receipt != nil {
		t.Fatalf("contested key admitted work: %+v %v", v, err)
	}
	if n := jobs(t, root); n != 1 {
		t.Fatalf("contested key ran again: %d operations", n)
	}
	if _, err := p.store.Load(ran); err != nil {
		t.Fatalf("operation that ran: %v", err)
	}
}

// A set-aside journal the start cannot put back gets one log line saying
// why, and its key refuses new work.
func TestSetAsideJournalThatStaysIsLogged(t *testing.T) {
	root := t.TempDir()
	p, err := openExecuting(t, root)
	if err != nil {
		t.Fatal(err)
	}
	s := submission(p, "mismatch")
	op := accept(t, p.Bind("alice"), s).OperationID
	record, err := p.store.Load(op)
	if err != nil {
		t.Fatal(err)
	}
	record.Spec = []byte(`{"source":"changed"}`)
	changed, err := record.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "jobs", op+".json"), changed, 0o600); err != nil {
		t.Fatal(err)
	}
	moved := setAsideAs(t, root, p.requestPath("alice", s.Identity), "20261211T000000.000000000Z")

	lines := captureLog(t)
	p, err = openExecuting(t, root)
	if err != nil {
		t.Fatal(err)
	}
	named := linesNaming(lines.lines(), moved)
	if len(named) != 1 || !strings.Contains(named[0], "stays set aside") || !strings.Contains(named[0], "does not match") {
		t.Fatalf("want one log line naming %s, got %q", moved, named)
	}
	if v, err := p.Bind("alice").Submit(s); err != nil || v.Outcome.String() != "unknown" || v.Receipt != nil {
		t.Fatalf("set-aside key admitted work: %+v %v", v, err)
	}
}
