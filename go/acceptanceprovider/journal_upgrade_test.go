package acceptanceprovider

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// specExecutor prepares the work spec its format names, with the private
// destination in place of %q. Two values with one profile stand for two
// releases of one executor.
type specExecutor struct{ format string }

func (specExecutor) Profile() string { return "test-v1" }
func (e specExecutor) Prepare(id, kind string, spec []byte) ([]byte, error) {
	return []byte(fmt.Sprintf(e.format, "private/"+id)), nil
}
func (specExecutor) Serve(context.Context, job.Store) error { return nil }

// finishOperation completes an operation through the executor's store.
func finishOperation(t *testing.T, p *Provider, id string) {
	t.Helper()
	store := p.executorStore(context.Background())
	claimed, err := store.Claim(id, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(id, claimed.Lease.Epoch, func(r *job.Record) error { r.State = job.StateComplete; return nil }); err != nil {
		t.Fatal(err)
	}
}

// interruptAfterJob leaves the next submission's journal prepared with its
// operation created, as a crash between the two writes does.
func interruptAfterJob(t *testing.T, p *Provider, key string) string {
	t.Helper()
	p.fault = func(at string) error {
		if at == "after-job" {
			return errors.New("interrupted")
		}
		return nil
	}
	defer func() { p.fault = nil }()
	s := submission(p, key)
	if v, err := p.Bind("alice").Submit(s); err != nil || v.Outcome.String() != "unknown" {
		t.Fatalf("interrupted submit: %+v %v", v, err)
	}
	j, _, err := p.readJournal("alice", s.Identity)
	if err != nil || j.Phase != "prepared" {
		t.Fatalf("interrupted journal: %+v %v", j, err)
	}
	return j.Receipt.OperationID
}

// A store one release wrote opens under the next release's executor. Finished
// work, published or still prepared, opens whatever the new spec is. Pending
// work opens when the new spec only adds members, with numbers and nulls
// compared decoded, and the store is refused when a stored member is gone or
// changed.
func TestStoreOpensAfterReleaseAddsWorkSpecField(t *testing.T) {
	cases := []struct {
		name, before, after string
		additive            bool
	}{
		{"added member", `{"d":%q}`, `{"d":%q,"verify":"sha256"}`, true},
		{"removed member", `{"d":%q,"verify":"sha256"}`, `{"d":%q}`, false},
		{"number spelled again", `{"d":%q,"n":1}`, `{"d":%q,"n":1.0}`, true},
		{"number changed", `{"d":%q,"n":1}`, `{"d":%q,"n":2}`, false},
		{"null added", `{"d":%q}`, `{"d":%q,"x":null}`, true},
		{"null kept beside a new member", `{"d":%q,"x":null}`, `{"d":%q,"x":null,"y":1}`, true},
		{"null removed", `{"d":%q,"x":null}`, `{"d":%q}`, false},
		{"null replaced", `{"d":%q,"x":null}`, `{"d":%q,"x":0}`, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			before, after := specExecutor{c.before}, specExecutor{c.after}
			p, err := OpenWithExecutor(root, "logical-owner", before)
			if err != nil {
				t.Fatal(err)
			}
			finished := accept(t, p.Bind("alice"), submission(p, "finished")).OperationID
			finishOperation(t, p, finished)
			preparedFinished := interruptAfterJob(t, p, "prepared-finished")
			finishOperation(t, p, preparedFinished)

			// Only finished work: the next release opens it, whatever it
			// prepares now.
			p, err = OpenWithExecutor(root, "logical-owner", after)
			if err != nil {
				t.Fatalf("finished work stopped the store opening: %v", err)
			}
			want := map[string]string{"finished": finished, "prepared-finished": preparedFinished}
			for key, id := range want {
				v, err := p.Bind("alice").Reconcile(submission(p, key).Identity)
				if err != nil || v.Receipt == nil || v.Receipt.OperationID != id {
					t.Fatalf("%s after the upgrade: %+v %v, want %s", key, v, err, id)
				}
			}

			// Pending work written by the first release.
			p, err = OpenWithExecutor(root, "logical-owner", before)
			if err != nil {
				t.Fatal(err)
			}
			pending := accept(t, p.Bind("alice"), submission(p, "pending")).OperationID
			p, err = OpenWithExecutor(root, "logical-owner", after)
			if !c.additive {
				if err == nil || !strings.Contains(err.Error(), "incompatible execution specification") {
					t.Fatalf("pending work with a changed spec member opened: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("a store the previous release wrote does not open after a spec member was added: %v", err)
			}
			want["pending"] = pending
			for key, id := range want {
				v, err := p.Bind("alice").Reconcile(submission(p, key).Identity)
				if err != nil || v.Receipt == nil || v.Receipt.OperationID != id {
					t.Fatalf("%s after the upgrade: %+v %v, want %s", key, v, err, id)
				}
			}
			if _, err := p.executorStore(context.Background()).Claim(pending, "worker", time.Minute); err != nil {
				t.Fatalf("pending work refused after the upgrade: %v", err)
			}
			if n := jobs(t, root); n != 3 {
				t.Fatalf("want 3 operations, got %d", n)
			}
		})
	}
}

// A finished journal whose operation record cannot be read while a changed
// spec would refuse it stays where it is: the store opens, nothing moves
// aside, and the journal answers once the record reads.
func TestFinishedJournalWithUnreadableRecordStaysInPlace(t *testing.T) {
	root := t.TempDir()
	before, after := specExecutor{`{"d":%q,"verify":"sha256"}`}, specExecutor{`{"d":%q}`}
	p, err := OpenWithExecutor(root, "logical-owner", before)
	if err != nil {
		t.Fatal(err)
	}
	s := submission(p, "finished")
	op := accept(t, p.Bind("alice"), s).OperationID
	finishOperation(t, p, op)
	path := p.requestPath("alice", s.Identity)

	release := holdJournalUnreadable(t, filepath.Join(root, "jobs", op+".json"))
	captureLog(t)
	p, err = OpenWithExecutor(root, "logical-owner", after)
	release()
	if err != nil {
		t.Fatalf("an unreadable record refused the store: %v", err)
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("journal left its place: %v", err)
	}
	if entries, _ := os.ReadDir(filepath.Join(p.requests(), unreadableFolder)); len(entries) != 0 {
		t.Fatalf("journal set aside on an unreadable record: %v", entries)
	}
	v, err := p.Bind("alice").Submit(s)
	if err != nil || v.Receipt == nil || v.Receipt.OperationID != op {
		t.Fatalf("same key once the record reads: %+v %v, want %s", v, err, op)
	}
	if n := jobs(t, root); n != 1 {
		t.Fatalf("want 1 operation, got %d", n)
	}
}
