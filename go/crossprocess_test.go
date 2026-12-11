package job

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

// A write in another process wakes the native watcher before this process
// asks the store for the record.
func TestAnotherProcessesWriteWakesNativeStore(t *testing.T) {
	if root := os.Getenv("JOB_CROSSPROCESS_STORE"); root != "" {
		s, err := NewFileStore(root)
		if err != nil {
			t.Fatal(err)
		}
		id := os.Getenv("JOB_CROSSPROCESS_ID")
		rec, err := s.Claim(id, "the-other-process", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Update(id, rec.Lease.Epoch, func(r *Record) error {
			r.Progress.Done = 42
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return
	}

	root := t.TempDir()
	s, err := NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.Submit(Record{Kind: "test", Spec: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	changes := requireNativeJobChanges(t, s)

	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAnotherProcessesWriteWakesNativeStore$")
	child.Env = append(os.Environ(), "JOB_CROSSPROCESS_STORE="+root, "JOB_CROSSPROCESS_ID="+id)
	if out, err := child.CombinedOutput(); err != nil {
		t.Fatalf("the other process: %v\n%s", err, out)
	}
	awaitJobChange(t, changes)
	if record, err := s.Load(id); err != nil || record.Progress.Done != 42 {
		t.Fatalf("the other process's write is not visible: %v (%v)", record, err)
	}
}
