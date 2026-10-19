package acceptanceprovider

import (
	"errors"
	"testing"
)

// ListUnfinished answers the accepted work of an owned root under its
// original binding and key, refuses a root of another execution profile,
// and holds at most maxUnfinishedSpecBytes of submissions, counting the
// rest as skipped.
func TestListUnfinishedReadsOwnedWorkWithinItsBounds(t *testing.T) {
	root := t.TempDir()
	executor := testExecutor{profile: "test-v1", prefix: "private/"}
	p, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"one", "two", "three"} {
		accept(t, p.Bind("alice"), submission(p, key))
	}
	works, skipped, err := ListUnfinished(root, executor)
	if err != nil || len(works) != 3 || skipped != 0 {
		t.Fatalf("works=%d skipped=%d err=%v", len(works), skipped, err)
	}
	keys := map[string]bool{}
	for _, w := range works {
		if w.Binding.Scope != "alice" || w.Submission.Kind != "download" {
			t.Fatalf("work = %+v", w)
		}
		keys[w.Submission.Identity.Key] = true
	}
	if !keys["one"] || !keys["two"] || !keys["three"] {
		t.Fatalf("keys = %v", keys)
	}
	if _, _, err := ListUnfinished(root, testExecutor{profile: "other-v1"}); !errors.Is(err, ErrIncompatibleStorage) {
		t.Fatalf("another profile read the root: %v", err)
	}
	saved := maxUnfinishedSpecBytes
	maxUnfinishedSpecBytes = 2 * len(submission(p, "x").Spec)
	t.Cleanup(func() { maxUnfinishedSpecBytes = saved })
	works, skipped, err = ListUnfinished(root, executor)
	if err != nil || len(works) != 2 || skipped != 1 {
		t.Fatalf("bounded works=%d skipped=%d err=%v", len(works), skipped, err)
	}
}
