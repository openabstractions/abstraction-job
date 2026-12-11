package job

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-job/go/rec"
)

// JOB-Y1, JOB-Y3, JOB-Y5: the relations travel in content and extensions.
// This reader keeps after@1 and group@1 critical, and the generated reader,
// which stands in for a reader that predates them, refuses the record.
func TestTreeRelationsRoundTripAndOlderReadersRefuse(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := Record{ID: "child-1", Kind: "download", Spec: []byte(`{"a":1}`)}
	if err := r.SetParent("parent-1"); err != nil {
		t.Fatal(err)
	}
	if err := r.SetDependencies(Dependencies{After: []string{"dep-1", "dep-2"}, On: AfterTerminal}); err != nil {
		t.Fatal(err)
	}
	if err := r.SetGroup("group-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(r); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load("child-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.ParentID() != "parent-1" || got.GroupID() != "group-1" {
		t.Fatalf("relations lost: parent %q group %q", got.ParentID(), got.GroupID())
	}
	if d := got.Dependencies(); d == nil || !slices.Equal(d.After, []string{"dep-1", "dep-2"}) || !d.Terminal() {
		t.Fatalf("dependencies lost: %+v", d)
	}
	for _, name := range []string{FeatureAfter, FeatureGroup} {
		if !slices.Contains(got.Critical, name) || !slices.Contains(got.Content, name) {
			t.Fatalf("%s not declared critical: content %v critical %v", name, got.Content, got.Critical)
		}
	}
	if slices.Contains(got.Critical, FeatureParent) || !slices.Contains(got.Content, FeatureParent) {
		t.Fatalf("parent@1 must be content and never critical: %v %v", got.Content, got.Critical)
	}
	// The store gates the claim until both dependencies have ended [JOB-Y3].
	if _, err := store.Claim("child-1", "owner", time.Minute); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("claimed before its dependencies ended: %v", err)
	}
	if orphans, _ := store.Orphans(); len(orphans) != 0 {
		t.Fatalf("offered before its dependencies ended: %v", orphans)
	}
	for _, dep := range []string{"dep-1", "dep-2"} {
		if _, err := store.Submit(Record{ID: dep, Kind: "download", Spec: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
		h, err := store.Claim(dep, "owner", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Update(dep, h.Lease.Epoch, func(r *Record) error { r.State = StateFailed; return nil }); err != nil {
			t.Fatal(err)
		}
	}
	// A lease holder's write keeps every relation.
	held, err := store.Claim("child-1", "owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update("child-1", held.Lease.Epoch, func(r *Record) error { r.Progress.Done = 3; return nil }); err != nil {
		t.Fatal(err)
	}
	b, err := got.Encode()
	if err != nil {
		t.Fatal(err)
	}
	var refusal *rec.Refusal
	if _, err := rec.Decode(b); !errors.As(err, &refusal) || refusal.Word != "unknown_critical" {
		t.Fatalf("a reader without after@1 and group@1 must refuse: %v", err)
	}
	// on complete: a failed dependency fails the job at its claim.
	strict := Record{ID: "child-3", Kind: "download", Spec: []byte(`{}`)}
	if err := strict.SetDependencies(Dependencies{After: []string{"dep-1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(strict); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Claim("child-3", "owner", time.Minute); !errors.Is(err, ErrTerminal) {
		t.Fatalf("a failed dependency let the job start: %v", err)
	}
	if r, _ := store.Load("child-3"); r.State != StateFailed || !strings.HasPrefix(r.Error, DependencyErrorPrefix) {
		t.Fatalf("dependent of a failed job: %+v", r)
	}
	// A child alone is readable by every reader.
	alone := Record{ID: "child-2", Kind: "download", Spec: []byte(`{}`)}
	if err := alone.SetParent("parent-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(alone); err != nil {
		t.Fatal(err)
	}
	loaded, _ := store.Load("child-2")
	b, _ = loaded.Encode()
	if _, err := rec.Decode(b); err != nil {
		t.Fatalf("a child must stay readable by an older reader: %v", err)
	}
}

func TestTreeRelationsRefuseUnmarkedOrMalformedData(t *testing.T) {
	cases := map[string]func(*Record){
		"after not critical": func(r *Record) {
			_ = r.SetDependencies(Dependencies{After: []string{"x"}})
			r.Critical = slices.DeleteFunc(r.Critical, func(n string) bool { return n == FeatureAfter })
		},
		"group not critical": func(r *Record) {
			_ = r.SetGroup("g")
			r.Critical = slices.DeleteFunc(r.Critical, func(n string) bool { return n == FeatureGroup })
		},
		"self dependency": func(r *Record) {
			_ = r.SetDependencies(Dependencies{After: []string{"a"}})
		},
		"unknown member in after data": func(r *Record) {
			_ = r.SetDependencies(Dependencies{After: []string{"x"}})
			r.Extensions[FeatureAfter] = []byte(`{"after":["x"],"until":"later"}`)
		},
	}
	for name, edit := range cases {
		r := Record{ID: "a", Kind: "k", Spec: []byte(`{}`), State: StatePending, Content: []string{FeatureBase}, Critical: []string{FeatureBase}}
		edit(&r)
		if err := r.Validate(); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
	if err := (&Record{}).SetDependencies(Dependencies{After: []string{"a"}, On: "soon"}); err == nil || !strings.Contains(err.Error(), "after on") {
		t.Fatalf("unknown on accepted: %v", err)
	}
	if err := (&Record{}).SetParent("../x"); err == nil {
		t.Fatal("path-shaped parent id accepted")
	}
}
