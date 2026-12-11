package acceptanceprovider

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// JOB-Y9: a descendant the cascade cannot cancel fails the parent's cancel
// with its cause, and every other descendant is still cancelled. Asking
// again once the descendant reads cancels it too.
func TestCascadingCancelReportsADescendantItCouldNotCancel(t *testing.T) {
	p, _ := openSetProvider(t)
	var reported []error
	p.SetErrorReporter(func(err error) { reported = append(reported, err) })
	alice := p.Bind("alice")
	parent := accept(t, alice, submission(p, "parent"))
	c1, c2 := member(p, "c1", `{}`), member(p, "c2", `{}`)
	c1.Parent, c2.Parent = parent.OperationID, parent.OperationID
	v := submitSet(t, alice, api.JobSet{Members: []api.SetMember{c1, c2}})
	broken := filepath.Join(p.store.Root(), "jobs", v.Receipts[0].OperationID+".json")
	saved, err := os.ReadFile(broken)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(broken, []byte("{not a record"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c, _ := alice.CancelWork(parent.Identity); c.Outcome != api.CancellationOutcomeUnavailable {
		t.Fatalf("a cancel that left a descendant running answered %+v", c)
	}
	if len(reported) == 0 || !strings.Contains(reported[len(reported)-1].Error(), v.Receipts[0].OperationID) {
		t.Fatalf("the cause was not reported: %v", reported)
	}
	if s := observe(t, p, "alice", v.Receipts[1]); !s.CancellationRequested {
		t.Fatalf("a readable descendant kept running: %+v", s)
	}
	if err := os.WriteFile(broken, saved, 0o600); err != nil {
		t.Fatal(err)
	}
	if c, _ := alice.CancelWork(parent.Identity); c.Outcome != api.CancellationOutcomeRequested && c.Outcome != api.CancellationOutcomeAlreadyTerminal {
		t.Fatalf("asking again answered %+v", c)
	}
	if s := observe(t, p, "alice", v.Receipts[0]); !s.CancellationRequested {
		t.Fatalf("asking again left the descendant running: %+v", s)
	}
}
