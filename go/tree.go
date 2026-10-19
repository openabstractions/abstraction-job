package job

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/openabstractions/abstraction-job/go/internal/recordinput"
	"github.com/openabstractions/abstraction-job/go/rec"
)

// The relations between jobs (ruling 2026-11-22 section 4, CONTRACT.md
// JOB-Y1 to JOB-Y9). Each is a name in content with its data under the same
// key in extensions; job.thrift's Record gains no field.
const (
	// FeatureParent names the job this one is a child of. Never critical: a
	// child is a complete job, and a reader that ignores the link may run it
	// alone [JOB-Y1].
	FeatureParent = "abstraction.job/parent@1"

	// FeatureAfter names the jobs this one waits for. Critical: a reader that
	// ignores it starts the job before its dependencies are met [JOB-Y3].
	FeatureAfter = "abstraction.job/after@1"

	// FeatureGroup names the group this job is a member of. Critical on every
	// member: a reader that ignores it publishes a member's output before the
	// group commits [JOB-Y5].
	FeatureGroup = "abstraction.job/group@1"
)

// AfterComplete and AfterTerminal are the words after@1's `on` holds.
const (
	AfterComplete = "complete"
	AfterTerminal = "terminal"
)

// MaxAfter bounds the dependencies one job names.
const MaxAfter = 64

// treeCritical is the critical names this implementation reads from
// extensions. The generated reader knows only the names job.thrift's
// vocabulary derives from fields, and refuses these as unknown_critical,
// which is what an older reader must do.
var treeCritical = map[string]bool{FeatureAfter: true, FeatureGroup: true}

type parentData struct {
	ID string `json:"id"`
}

// Dependencies is after@1's data: the ids a job waits for, and whether it
// waits for their completion or only for their end.
type Dependencies struct {
	After []string `json:"after"`
	On    string   `json:"on,omitempty"`
}

// Terminal reports whether the job starts once its dependencies have ended
// however they ended.
func (d Dependencies) Terminal() bool { return d.On == AfterTerminal }

type groupData struct {
	ID string `json:"id"`
}

func strictJSON(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data")
	}
	return nil
}

func treeID(id string) bool { return checkID(id) == nil && len(id) <= 128 }

// ParentID is the id of the job this record is a child of, or "".
func (r *Record) ParentID() string {
	raw, ok := r.Extensions[FeatureParent]
	if !ok {
		return ""
	}
	var d parentData
	if strictJSON(raw, &d) != nil || !treeID(d.ID) {
		return ""
	}
	return d.ID
}

// Dependencies is the record's after@1, or nil when it names none.
func (r *Record) Dependencies() *Dependencies {
	raw, ok := r.Extensions[FeatureAfter]
	if !ok {
		return nil
	}
	var d Dependencies
	if strictJSON(raw, &d) != nil {
		return nil
	}
	if d.On == "" {
		d.On = AfterComplete
	}
	return &d
}

// GroupID is the group this record is a member of, or "".
func (r *Record) GroupID() string {
	raw, ok := r.Extensions[FeatureGroup]
	if !ok {
		return ""
	}
	var d groupData
	if strictJSON(raw, &d) != nil || !treeID(d.ID) {
		return ""
	}
	return d.ID
}

func (r *Record) setExtension(name string, v any, critical bool) error {
	raw, err := marshalCompact(v)
	if err != nil {
		return err
	}
	if r.Extensions == nil {
		r.Extensions = map[string]json.RawMessage{}
	}
	r.Extensions[name] = raw
	if !contains(r.Content, name) {
		r.Content = append(r.Content, name)
	}
	if critical && !contains(r.Critical, name) {
		r.Critical = append(r.Critical, name)
	}
	return nil
}

// SetSubmitted carries one extension a submission set into the record at
// acceptance, named in content and never critical [JOB-A20]. The kind's
// provider declared name settable at submission; this layer reads neither
// the name nor the value. A name of this layer's own, such as parent@1, is
// refused: relations come from the set's members, never from an extension.
func (r *Record) SetSubmitted(name string, value json.RawMessage) error {
	if name == "" || strings.HasPrefix(name, "abstraction.job/") || !json.Valid(value) {
		return fmt.Errorf("%w: submission extension %q", ErrInvalid, name)
	}
	return r.setExtension(name, value, false)
}

// SetParent makes the record a child of the job with this id [JOB-Y1].
func (r *Record) SetParent(id string) error {
	if !treeID(id) {
		return fmt.Errorf("%w: parent id %q", ErrInvalid, id)
	}
	return r.setExtension(FeatureParent, parentData{ID: id}, false)
}

// SetDependencies makes the record wait for these jobs, and marks after@1
// critical [JOB-Y3].
func (r *Record) SetDependencies(d Dependencies) error {
	if err := d.Validate(); err != nil {
		return err
	}
	if d.On == AfterComplete {
		d.On = ""
	}
	return r.setExtension(FeatureAfter, d, true)
}

// SetGroup makes the record a member of this group, and marks group@1
// critical [JOB-Y5].
func (r *Record) SetGroup(id string) error {
	if !treeID(id) {
		return fmt.Errorf("%w: group id %q", ErrInvalid, id)
	}
	return r.setExtension(FeatureGroup, groupData{ID: id}, true)
}

// Validate checks the ids and the on word.
func (d Dependencies) Validate() error {
	if len(d.After) == 0 || len(d.After) > MaxAfter {
		return fmt.Errorf("%w: after names 1 to %d jobs", ErrInvalid, MaxAfter)
	}
	if d.On != "" && d.On != AfterComplete && d.On != AfterTerminal {
		return fmt.Errorf("%w: after on %q", ErrInvalid, d.On)
	}
	seen := map[string]bool{}
	for _, id := range d.After {
		if !treeID(id) || seen[id] {
			return fmt.Errorf("%w: after id %q", ErrInvalid, id)
		}
		seen[id] = true
	}
	return nil
}

// validateTree checks each relation's data and that a critical relation is
// marked critical, so a writer cannot hand an older reader a dependency or a
// group it may ignore.
func (r *Record) validateTree() error {
	if raw, ok := r.Extensions[FeatureParent]; ok {
		var d parentData
		if strictJSON(raw, &d) != nil || !treeID(d.ID) || d.ID == r.ID {
			return fmt.Errorf("%w: %s", ErrInvalid, FeatureParent)
		}
	}
	if raw, ok := r.Extensions[FeatureAfter]; ok {
		var d Dependencies
		if strictJSON(raw, &d) != nil || d.Validate() != nil || slices.Contains(d.After, r.ID) {
			return fmt.Errorf("%w: %s", ErrInvalid, FeatureAfter)
		}
	}
	if raw, ok := r.Extensions[FeatureGroup]; ok {
		var d groupData
		if strictJSON(raw, &d) != nil || !treeID(d.ID) {
			return fmt.Errorf("%w: %s", ErrInvalid, FeatureGroup)
		}
	}
	for name := range treeCritical {
		if _, ok := r.Extensions[name]; ok && !contains(r.Critical, name) {
			return fmt.Errorf("%w: %s is present and not marked critical", ErrInvalid, name)
		}
	}
	return nil
}

// generatedDecode is rec.Decode for a record whose critical list names after@1
// or group@1. The generated reader refuses those names as unknown_critical.
// This reader knows them: it checks that each one's data is present and named
// in content, proves every other rule against the generated reader with the
// names set aside, and restores them.
func generatedDecode(b []byte) (*rec.Record, error) {
	v, err := rec.Decode(b)
	var refusal *rec.Refusal
	if err == nil || !errors.As(err, &refusal) || refusal.Word != "unknown_critical" {
		return v, err
	}
	in, e := recordinput.Decode(b)
	if e != nil {
		return nil, err
	}
	written := slices.Clone(in.Critical)
	kept := in.Critical[:0:0]
	held := false
	for _, name := range in.Critical {
		if !treeCritical[name] {
			kept = append(kept, name)
			continue
		}
		if _, ok := in.Extensions[name]; !ok || !slices.Contains(in.Content, name) {
			return nil, err
		}
		held = true
	}
	if !held {
		return nil, err
	}
	in.Critical = kept
	v, e = rec.Decode(recordinput.Encode(in))
	if e != nil {
		return nil, e
	}
	v.Critical = v.Critical[:0]
	for _, name := range written {
		if !rec.ContentStripCritical[name] {
			v.Critical = append(v.Critical, name)
		}
	}
	return v, nil
}

// DependencyErrorPrefix begins the error of a record failed because a job it
// depends on, or a member of its group, did not complete [JOB-Y3, JOB-Y5].
const DependencyErrorPrefix = "abstraction.job/dependency:"

// DependenciesEnded reports whether every dependency of r has ended as its
// after@1 requires, and the first dependency that ended it, if one did. A
// dependency this store does not hold counts as not yet ended [JOB-Y3].
func (s *FileStore) DependenciesEnded(r *Record) (ready bool, broken string) {
	d := r.Dependencies()
	if d == nil {
		return true, ""
	}
	ready = true
	for _, id := range d.After {
		dep, err := s.Load(id)
		if err != nil {
			ready = false
			continue
		}
		switch {
		case dep.State == StateComplete:
		case dep.State.Terminal() && d.Terminal():
		case dep.State.Terminal():
			return false, id
		default:
			ready = false
		}
	}
	return ready, ""
}

// FailDependent ends an unheld, unfinished record as failed for a dependency
// or a group that did not complete. It is the one write a store makes without
// a lease beside intent, and it writes only onto a record nobody holds
// [JOB-Y3, JOB-S4].
func (s *FileStore) FailDependent(id, cause string) (*Record, error) {
	return s.change(id, func(r *Record) error {
		if r.State.Terminal() {
			return fmt.Errorf("%w: %s is %s", ErrTerminal, id, r.State)
		}
		if r.Lease.Held(s.now()) {
			return fmt.Errorf("%w: %s holds it", ErrLeaseHeld, r.Lease.Owner)
		}
		r.State, r.Error = StateFailed, DependencyErrorPrefix+cause
		r.UpdatedAt = At(s.now())
		return nil
	})
}
