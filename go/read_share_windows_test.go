package job

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// A job record read in either access mode shares delete: the record's
// writer replaces it while the read holds it, and the read keeps the
// previous record.
func TestJobRecordReadHoldDoesNotBlockUpdate(t *testing.T) {
	s, _ := newTestStore(t)
	id, err := s.Submit(sampleRecord())
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := s.Claim(id, "go-worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	path, err := s.recordPath(id)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"read-write", "read-only"} {
		held, err := openRecord(path)
		if err != nil {
			t.Fatal(err)
		}
		before, err := io.ReadAll(held)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := held.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Update(id, claimed.Lease.Epoch, func(r *Record) error {
			r.SetCheckpoint(testCheckpoint{Proven: int64(len(step))})
			return nil
		}); err != nil {
			t.Fatalf("update while a %s read holds the record: %v", step, err)
		}
		if again, err := io.ReadAll(held); err != nil || !bytes.Equal(again, before) {
			t.Fatalf("held %s read changed: %v", step, err)
		}
		held.Close()
	}
}
