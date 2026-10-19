package acceptanceprovider

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// declaringExecutor declares one extension settable at submission, as the
// download provider declares schedule@1. It also declares a job-layer name,
// which the provider never keeps.
type declaringExecutor struct{ testExecutor }

func (declaringExecutor) SubmitExtensions(kind string) []string {
	if kind != "download" {
		return nil
	}
	return []string{"example.test/class@1", job.FeatureParent}
}

// A declared submission extension is stored once, at acceptance, and lands in
// the operation record named in content and never critical. Undeclared keys
// and the job layer's own names are dropped with one log line. A duplicate
// whose extensions differ is the same submission, and the stored journal
// recovers across a restart under its storage feature [JOB-A20].
func TestSubmissionExtensionsAreDeclaredStoredOnceAndNeverCritical(t *testing.T) {
	root := t.TempDir()
	executor := declaringExecutor{testExecutor{profile: "test-v1", prefix: "private/"}}
	p, err := OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var logged []string
	p.SetErrorReporter(func(err error) { mu.Lock(); logged = append(logged, err.Error()); mu.Unlock() })
	s := submission(p, "extended")
	r := acceptWith(t, p.Bind("alice"), s, map[string]api.Raw{
		"example.test/class@1":    `{ "class" : "interactive" }`,
		"example.test/other@1":    `1`,
		job.FeatureParent:         `{"id":"1-aa"}`,
		"abstraction.job/group@1": `{"id":"1-bb"}`,
	})
	rec, err := p.store.Load(r.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Extensions) != 1 || compact(rec.Extensions["example.test/class@1"]) != `{"class":"interactive"}` {
		t.Fatalf("record extensions %v", rec.Extensions)
	}
	if !slices.Contains(rec.Content, "example.test/class@1") || slices.Contains(rec.Critical, "example.test/class@1") || rec.ParentID() != "" || rec.GroupID() != "" {
		t.Fatalf("content %v critical %v", rec.Content, rec.Critical)
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "example.test/other@1") || !strings.Contains(logged[0], job.FeatureParent) {
		t.Fatalf("log lines %q", logged)
	}
	if !slices.Contains(p.config.Features, StorageFeatureExtensions) {
		if _, marked := p.features.Load(StorageFeatureExtensions); !marked {
			t.Fatal("the extensions storage feature is unrecorded")
		}
	}
	if again := acceptWith(t, p.Bind("alice"), s, map[string]api.Raw{"example.test/class@1": `{"class":"background"}`}); again.OperationID != r.OperationID {
		t.Fatal("different extensions made a second operation")
	}
	// A Submit of the same identity is the same request [JOB-A20].
	if again := accept(t, p.Bind("alice"), s); again.OperationID != r.OperationID {
		t.Fatal("a Submit of the same identity made a second operation")
	}
	p, err = OpenWithExecutor(root, "logical-owner", executor)
	if err != nil {
		t.Fatal(err)
	}
	if again := accept(t, p.Bind("alice"), s); again.OperationID != r.OperationID {
		t.Fatal("the journal did not recover")
	}
	if rec, err = p.store.Load(r.OperationID); err != nil || compact(rec.Extensions["example.test/class@1"]) != `{"class":"interactive"}` {
		t.Fatalf("after restart: %v %v", rec, err)
	}
}

// Each member of a set carries its own declared extensions, and a provider
// whose executor declares none drops them all [JOB-A20].
func TestSetMembersCarryTheirExtensions(t *testing.T) {
	p, err := OpenWithExecutor(t.TempDir(), "logical-owner", declaringExecutor{testExecutor{profile: "test-v1", prefix: "private/"}})
	if err != nil {
		t.Fatal(err)
	}
	a, b := member(p, "a", `{"n":1}`), member(p, "b", `{"n":2}`)
	a.Extensions = map[string]api.Raw{"example.test/class@1": `"a"`}
	v := submitSet(t, p.Bind("alice"), api.JobSet{Members: []api.SetMember{a, b}})
	for i, want := range []string{`"a"`, ""} {
		rec, err := p.store.Load(v.Receipts[i].OperationID)
		if err != nil {
			t.Fatal(err)
		}
		if got := compact(rec.Extensions["example.test/class@1"]); got != want {
			t.Fatalf("member %d carries %q, want %q", i, got, want)
		}
	}

	plain, err := OpenWithExecutor(t.TempDir(), "logical-owner", testExecutor{profile: "test-v1", prefix: "private/"})
	if err != nil {
		t.Fatal(err)
	}
	s := submission(plain, "undeclared")
	r := acceptWith(t, plain.Bind("alice"), s, map[string]api.Raw{"example.test/class@1": `"x"`})
	rec, err := plain.store.Load(r.OperationID)
	if err != nil || len(rec.Extensions) != 0 {
		t.Fatalf("an undeclared extension reached the record: %v %v", rec, err)
	}
}

// acceptWith submits s with extensions and returns its receipt.
func acceptWith(t *testing.T, c api.RecoverableAcceptance, s api.Submission, extensions map[string]api.Raw) api.Receipt {
	t.Helper()
	v, err := c.SubmitWithExtensions(api.SubmissionWithExtensions{Submission: s, Extensions: extensions})
	if err != nil || v.Outcome.String() != "accepted" || v.Receipt == nil {
		t.Fatalf("submit with extensions: %+v %v", v, err)
	}
	return *v.Receipt
}

func compact(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return string(raw)
	}
	return b.String()
}
