// Package job is a handle to work that is happening somewhere else.
//
// Every other abstraction in this project sits on it. The reason it exists is
// forced rather than stylistic: implementations may live in another process (a
// system service) or on another machine (a NAS), so the thing an application
// holds is not the work. It is a reference to work, and the work outlives the
// application that asked for it. Once that is true, sleeping, crashing and
// restarting stop being special cases — they are all just the owner going away.
//
// What crosses the boundary is a reference, not a closure and not a future —
// both of those die with the process that made them, and this record has to
// survive exactly that.
//
// The cross-language contract is the SEMANTICS, not this struct's bytes: a claim
// is exclusive, an epoch only increases, a successor resumes only from what a
// predecessor proved, and a provider may not change what an operation means. A
// Go program can hand work to a Python program because both implement those
// rules, not because both parse the same JSON. How a record is represented, and
// how it reaches the other side, belong to the binding underneath — see Store.
//
// An earlier version of this comment said the record "on disk, in JSON" WAS the
// contract. That sentence was believed, and it cost: an encoding was promoted to
// a contract, the filesystem became the IPC by default, and the name FileStore
// reached nine public signatures as far up as model.Submit.
//
// # What this package does NOT know
//
// It does not know what the work IS. Spec and Checkpoint are opaque here, and
// Kind says who can read them. A download's artifact, sources and destination
// live in a download's spec, not in this file.
//
// That separation is the whole reason this record can settle. An earlier version
// carried artifact, sources and sink directly, which meant every improvement to
// downloading — mirrors, chunk manifests, webseeds — forced a schema change on a
// record that Go, Python and eventually C++ all have to agree about. Google's
// long-running operations reached the same conclusion with an opaque `metadata`
// typed by the method that created it.
package job

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	timestampwire "github.com/openabstractions/abstraction-job/go/rec"
	"math"
	"sort"
	"strings"
	"time"

	input "github.com/openabstractions/abstraction-job/go/internal/recordinput"
	"github.com/openabstractions/abstraction-job/go/rec"
)

// SchemaVersion is bumped when a change would stop an older reader from safely
// continuing a job written by a newer writer. Readers must refuse a record whose
// schema they do not know rather than guess at it: a misread record means two
// processes disagreeing about how much work is done, which is the one failure
// this design exists to prevent.
//
// History, kept because each bump cost something and the next one should have to
// justify itself against these:
//
//	1  first cut.
//	2  added Delegation. v1 assumed whoever held the lease was also moving the
//	   bytes; Windows BITS takes the whole job, works under its own service
//	   account while every process that asked is closed, and hands back only a
//	   GUID. A v1 reader would have seen no progress and concluded it had stalled.
//	3  moved artifact, sources and sink out into an opaque Spec, and generalised
//	   Progress. Those were download concepts sitting in the generic layer, so
//	   download could not evolve without changing everyone's schema. This is the
//	   bump that is supposed to stop the bumps.
//	4  added Intent. It had to be a bump rather than an optional extra: a reader
//	   that does not know this field keeps working on a job somebody asked to
//	   stop, which is precisely the partly-understood record the schema check
//	   exists to refuse. Note what it is NOT — it is not in Spec, because Spec is
//	   opaque to this layer and every reader must understand a stop request.
//	5  added Progress.Step. A bump only because Go decodes with
//	   DisallowUnknownFields, NOT because the field carries weight: a step is
//	   advisory, and a reader that ignored one would still be correct about
//	   everything that matters. It is the first bump where the OLD reader would
//	   have been safe, and it is worth saying so, because that is the argument
//	   for tolerating unknown fields rather than the argument for a version 6.
//
// The data features this implementation understands, and writes.
//
// A name is namespaced and versioned: "abstraction.job/base@1". The version is
// part of the name rather than a separate field, so an incompatible change to
// one feature is a NEW name that old readers correctly fail to recognise, while
// every other feature in the record stays readable.
const (
	// FeatureBase is the record every reader must understand: id, kind, state,
	// spec, checkpoint, progress, lease. Always present and always critical —
	// a reader that cannot read this cannot do anything at all.
	FeatureBase = "abstraction.job/base@1"

	// FeatureIntent is what somebody WANTS to happen. Critical whenever present:
	// a reader that ignores it works on a job somebody asked to stop.
	FeatureIntent = "abstraction.job/intent@1"

	// FeatureDelegation is that the work is being done by an external system.
	// Critical: a reader that misses it would adopt a job BITS is already
	// running and fetch the same bytes twice.
	FeatureDelegation = "abstraction.job/delegation@1"

	// FeatureStep is which phase of multi-phase work is happening now. NEVER
	// critical: it is advisory, for telling a person what is going on, and a
	// reader that ignores it is correct about everything that matters.
	FeatureStep = "abstraction.job/step@1"

	// FeatureTerminal is that a finished record is closed to its own lease
	// holder: no update, no release, no intent. It names a RULE rather than a
	// field, which is why it went out under an unchanged name and why a
	// published reader walks a complete job back to pending on a record this
	// tree wrote. Declared whenever State is terminal, and critical there,
	// because a reader that does not know the rule is exactly the reader that
	// breaks it.
	FeatureTerminal = "abstraction.job/terminal@1"

	// FeatureRecall is that the issuer has asked the holder to give the lease
	// back: lease.recall, and the rules that come with it — a renew never
	// extends past `until`, the holder cannot re-claim to shed it, and the lease
	// lapsing at `until` is the eviction. Critical whenever present.
	FeatureRecall = "abstraction.job/recall@1"
)

// known is what this implementation can read. A record naming anything else in
// Critical is refused.
var known = map[string]bool{
	FeatureBase:       true,
	FeatureIntent:     true,
	FeatureDelegation: true,
	FeatureStep:       true,
	FeatureTerminal:   true,
	FeatureRecall:     true,
	FeatureEnvelope:   true,
	// A checkpoint of proven ranges. Defined in ranges.go, and readable here
	// even though it describes the contents of a field this layer treats as
	// opaque: a record that wrongly marks it critical is still one this
	// implementation can act on.
	FeatureRanges: true,
	// The relations between jobs, read from extensions (tree.go).
	FeatureParent: true,
	FeatureAfter:  true,
	FeatureGroup:  true,
}

// legacySchemas maps the integer this format used to carry onto the features that
// version implied.
//
// The integer is no longer WRITTEN. It is still read, because stores full of
// version 3 and 4 records exist on real disks and on a NAS, and refusing them
// would orphan work in flight for no reason — the mapping is exact, not a
// guess, so nothing is being assumed about what those records contain.
var legacySchemas = map[int][]string{
	3: {FeatureBase},
	4: {FeatureBase, FeatureIntent},
	5: {FeatureBase, FeatureIntent, FeatureStep},
}

// KnownFeatures is every content-set name this implementation can read, sorted.
//
// Exported so a harness can diff one implementation's roster against another's.
// Three readers that do not know the same names are not three implementations
// of one contract, and nothing could see that until this was askable.
func KnownFeatures() []string {
	names := make([]string, 0, len(known))
	for name := range known {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// NeverCritical reports whether a name is advisory by its own definition, so a
// record marking it critical is relaying a refusal this layer will not pass on.
func NeverCritical(name string) bool { return neverCritical[name] }

// Understands reports whether this implementation can safely act on a record.
//
// Only Critical is consulted. Content is informational: a name there that
// nobody here knows is data to carry, not a reason to stop.
func Understands(critical []string) (string, bool) {
	for _, name := range critical {
		if !known[name] {
			return name, false
		}
	}
	return "", true
}

// Timestamp is a time that always serialises identically, in UTC, with exactly
// six fractional digits and a trailing Z.
//
// It exists because Go's default encoding for time.Time is RFC3339Nano, which
// TRIMS trailing zeros: Go wrote "…T06:23:11.22275Z" for the same instant that
// Python wrote as "…T06:23:11.222750Z". Both are valid RFC 3339 and both parse
// correctly, so nothing failed — the record simply changed bytes every time
// the two implementations took turns, and a diff of a job's history became
// meaningless. The cross-language conformance test caught it; no unit test in
// either language could have, because each was self-consistent.
//
// Six digits rather than nine because Python's datetime holds microseconds and
// cannot represent nanoseconds. The contract is set by the least precise
// participant, not the most.
type Timestamp struct{ time.Time }

func At(t time.Time) Timestamp { return Timestamp{t.UTC().Truncate(time.Microsecond)} }

func (t Timestamp) MarshalJSON() ([]byte, error) {
	b, err := json.Marshal(wireTime(t))
	if err != nil {
		return nil, err
	}
	if _, err := input.DecodeTimestampValue(append(append([]byte(`{"value":`), b...), '}')); err != nil {
		return nil, codecError(err)
	}
	return b, nil
}

func (t *Timestamp) UnmarshalJSON(b []byte) error {
	v, err := input.DecodeTimestampValue(append(append([]byte(`{"value":`), b...), '}'))
	if err != nil {
		return codecError(err)
	}
	parsed, err := nativeTime(v.Value)
	if err == nil {
		*t = parsed
	}
	return err
}

// State is where a job is. The states that matter are the ones that exist
// because the process doing the work and the process that wants the result are
// not the same process — see StateTransferred.
type State string

const (
	// StatePending has been submitted and nobody is working on it.
	StatePending State = "pending"
	// StateRunning has a live lease, or a live delegation.
	StateRunning State = "running"
	// StateTransferred is finished and proven, but the result has not been
	// taken delivery of.
	//
	// Not bureaucracy. BITS will not hand over a file until Complete() is
	// called, and a job left unacknowledged sits in its queue for 90 days; the
	// survey found this same two-phase shape everywhere the worker and the
	// consumer are different processes. Collapse the two states and you cannot
	// express "the service finished this while the app was closed", which is
	// the case this project exists for.
	StateTransferred State = "transferred"
	// StateComplete has been taken delivery of. Terminal.
	StateComplete State = "complete"
	// StateFailed gave up. Terminal until something re-submits it.
	StateFailed State = "failed"
	// StateCancelled was abandoned on purpose. Terminal.
	StateCancelled State = "cancelled"
)

func (s State) Terminal() bool {
	switch s {
	case StateComplete, StateFailed, StateCancelled:
		return true
	}
	return false
}

func (s State) Valid() bool {
	switch s {
	case StatePending, StateRunning, StateTransferred, StateComplete, StateFailed, StateCancelled:
		return true
	}
	return false
}

// Want is what somebody wants to happen, as opposed to what is happening.
type Want string

const (
	// WantRun is the default, and what an absent Intent means.
	WantRun Want = "run"
	// WantPause stops work and keeps everything. Not terminal: the job becomes
	// unavailable to sweeps until the intent changes back.
	WantPause Want = "pause"
	// WantCancel abandons the work on purpose. Terminal once honoured.
	WantCancel Want = "cancel"
)

func (w Want) Valid() bool {
	switch w {
	case WantRun, WantPause, WantCancel:
		return true
	}
	return false
}

// Intent is the desired state, separate from the observed one.
//
// # Why this exists, which is not "so there can be a pause button"
//
// Every write to a record needs the lease, and whoever wants a change is almost
// never holding it: a person clicks cancel in an application while a service on
// another machine moves the bytes. Before this field that was inexpressible —
// Cancel returned an error saying so — and the only alternative was to steal the
// job, which is the single thing the lease exists to prevent.
//
// So desired and observed are separated, which is what every system that has met
// this problem does: Kubernetes has spec against status with a deletionTimestamp
// anyone may set, Temporal records cancellation-requested apart from the run
// state, systemd distinguishes wanted from active, BITS exposes a state its own
// service polls. Nothing here is specific to downloading.
//
// # The rules
//
//  1. Anyone may write it, lease or no lease. It is the ONE field exempt, and
//     that exemption is the point.
//  2. Only the lease holder may write State. Unchanged.
//  3. An owner MUST check it at least as often as it checkpoints AND before it
//     starts, and move toward it. An owner that reads a record and ignores this
//     is not an implementation of this abstraction.
//  4. WantCancel must be honoured by everything. Stopping is universal.
//  5. WantPause must be honoured by implementations that advertise it; one that
//     cannot must FAIL the job with a reason rather than carry on, because a
//     pause that quietly does nothing is worse than a refusal.
//  6. A paused job is NOT an orphan unless it is still RUNNING — see
//     Record.Stranded. A sweep that adopted a paused job would resume it a
//     moment after somebody stopped it, which is the same trap TRANSFERRED set
//     when it cost a NAS 313 MB for looking abandoned while it was merely
//     waiting. Rule 3 and this one are one rule in two places: only sweeping
//     restarts a stopped download, only checking strands it forever.
//  7. Once State is terminal, this is history.
type Intent struct {
	Want Want `json:"want"`
	// By is who asked. Not decoration: a job sitting against somebody's wish is
	// one of the few things that cannot be worked out from the outside, and
	// "which process asked for this" is the first question anyone has.
	By string    `json:"by,omitempty"`
	At Timestamp `json:"at,omitempty"`
}

// Progress is deliberately thin: two numbers and a timestamp, in units the Kind
// defines (bytes, for a download).
//
// It is best-effort and explicitly NOT monotonic — a job that resumes from a
// checkpoint after a crash can legitimately report a smaller Done than it did
// before. Nothing may make a decision on it. Anything richer belongs in the
// Kind's own Checkpoint.
//
// The survey looked for a standard here and found five systems refusing to
// define one — LRO, Temporal, Kubernetes, systemd and HTTP 202 all decline.
// Progress got standardised only where somebody had to draw a progress bar.
type Progress struct {
	Done      int64     `json:"done"`
	Total     int64     `json:"total,omitempty"` // 0 means unknown
	UpdatedAt Timestamp `json:"updated_at"`
	// Step is which phase is happening now, for work that has more than one.
	// Optional, and absent means what every record before it meant: one
	// unnamed phase.
	Step *Step `json:"step,omitempty"`
}

// Step is which phase of a multi-phase job is happening now.
//
// # Why this is in the record and not the Kind's checkpoint
//
// A checkpoint is opaque, so only a reader that knows the Kind can render it.
// Progress is the one thing a GENERIC reader has to be able to display — a
// supervisor's status output, a download manager listing work of every kind —
// without knowing what the work is. Put phases in the checkpoint and only a
// download-aware UI can say "copying from the NAS"; everything else shows a
// number that has not moved for ten minutes.
//
// # What made it necessary
//
// A download delegated to a NAS is two transfers, and only the first was ever
// visible. The far side fetched 40 GB from the internet and reported done; then
// this machine copied those 40 GB back across a share, and re-hashed them, with
// the record still showing the first transfer's numbers the whole time. A person
// watching saw a finished download doing nothing, for minutes, twice over.
//
// # The rule, which is the same rule Progress already has
//
// ADVISORY ONLY. Nothing may decide anything on a step — not what to do next,
// not whether work is finished, not whether to retry. The moment something
// branches on `Ordinal == 2`, a workflow engine has been smuggled into a record
// whose entire value is that it describes work without prescribing it. State is
// what a job IS; a step is what to tell a person it is doing.
//
// Name is opaque to this layer, exactly like Kind and Spec: it is chosen by
// whoever writes it, relayed untouched, and never branched on here.
type Step struct {
	// Name is what to call this phase to a person. "fetching", "copying from
	// nas", "verifying".
	Name string `json:"name"`
	// Ordinal is which phase this is, counting from one.
	Ordinal int `json:"ordinal"`
	// Of is how many there are, or 0 when the writer does not know — a chain
	// that may grow a hop cannot always say in advance.
	Of int `json:"of,omitempty"`
	// Done and Total are this phase's own units, which need not be the job's.
	// Hashing counts the same bytes a second time; the overall numbers must not
	// double because of it.
	Done  int64 `json:"done,omitempty"`
	Total int64 `json:"total,omitempty"`
}

// Lease is the right to work on a job, held for a bounded time.
//
// Epoch is the part that matters. It increases by one every time the job is
// claimed, and every write must present the epoch it holds. A process that was
// asleep when its lease expired wakes up believing it still owns the job; its
// writes carry a stale epoch and are refused. Without that, two owners work on
// one job and the result is damage both of them believe they produced correctly.
type Lease struct {
	Owner     string    `json:"owner"`
	Epoch     int64     `json:"epoch"`
	ExpiresAt Timestamp `json:"expires_at"`
	Recall    *Recall   `json:"recall,omitempty"`
}

// Recall is the issuer asking for the lease back, which is the half of a lease
// this design lacked: ours expired and none could be revoked early with a
// reason the holder could act on.
//
// It is not an intent. Intent is what the user wants of the job; a recall is
// what the issuer demands of the resource, and it is addressed to one holding —
// the epoch it was decided against — so a claim replaces it with nothing.
//
// The fallback is the lease lapsing at Until, which Recall itself arranges by
// moving ExpiresAt earlier and Renew keeps by never extending past it. That is
// WDDM's shape rather than Android's: residency ends whether or not the holder
// trimmed, and the holder finds out on its next write. A lease cannot kill a
// process on another machine, but it can stop believing in it.
//
// Reason is opaque here, chosen by the issuer for the holder's kind, exactly as
// Kind scopes Spec. It is required: a recall without one is a cancel wearing
// the wrong field.
type Recall struct {
	Reason string    `json:"reason"`
	By     string    `json:"by,omitempty"`
	At     Timestamp `json:"at"`
	Until  Timestamp `json:"until"`
}

// Held reports whether the lease is still valid at now.
func (l Lease) Held(now time.Time) bool {
	return l.Owner != "" && now.Before(l.ExpiresAt.Time)
}

// Recalled reports whether the issuer has asked for this lease back. A holder
// checks it wherever it checks Intent, and yields by Until or is evicted.
func (l Lease) Recalled() bool { return l.Recall != nil }

// Delegation records that the work has been handed to something outside this
// process entirely — a system service, a daemon on a NAS — which is now doing it.
//
// This is not an accommodation for one tool; it is the architecture. An
// application's worker hands off to a system service when one is present, and
// the system service hands off to the NAS when one is configured. The
// application never learns which did the work.
//
// When Delegation is set, Progress is a CACHE of what the external system last
// reported, not a measurement anyone here made. The external system is the truth.
type Delegation struct {
	// System names the delegate — "bits", "nas". Chooses who can interpret
	// ExternalID.
	System string `json:"system"`
	// ExternalID is that system's own handle, opaque here. For BITS it is the
	// job GUID, which outlives every process involved and survives a reboot.
	ExternalID string `json:"external_id"`
	// Delivered records that the delegate has been told to hand the result
	// over — BITS calls this Complete(), and until it happens the file is not
	// the caller's. Forgetting the step leaks jobs until BITS reaps them 90
	// days later.
	Delivered bool `json:"delivered,omitempty"`
}

// Record is the whole job, and it is the cross-language contract.
//
// Everything a different process — in a different language, after a reboot —
// needs in order to continue this work must be in here, because nothing else
// survives.
type Record struct {
	// Content names the data features this record carries.
	//
	// # Why this is not a version number
	//
	// A version conflates WHAT CHANGED with WHAT YOU MUST UNDERSTAND. "schema 5"
	// cannot tell a reader which part it is missing, so the only safe response
	// to any unknown version is to refuse the whole record — including the
	// overwhelmingly common case where the addition was decoration the reader
	// could have ignored and carried on. Every bump therefore cost three
	// implementations, three readable-version lists and a conformance harness,
	// and made older binaries refuse records they would have handled correctly.
	//
	// A named set makes the question per-feature: a reader checks what it does
	// not know, and only then asks whether that matters.
	Content []string `json:"content"`

	// Critical is the subset of Content a reader MUST understand or refuse the
	// record entirely.
	//
	// This is the distinction that makes the whole mechanism work rather than
	// just renaming the version. Not knowing the step feature is harmless: it is
	// advisory, and a reader that ignores it is still correct about everything
	// that matters. Not knowing the intent feature is not harmless at all — it
	// means carrying on with a job somebody asked to stop, which is the
	// partly-understood record this check exists to refuse.
	//
	// X.509 settled the fallback decades ago with critical certificate
	// extensions (RFC 5280 §4.2). JOSE settled the shape: "crit" (RFC 7515
	// §4.1.11) is a parallel list naming things that must appear elsewhere in
	// the same header, which is why Encode drops a critical name that is not in
	// Content rather than keeping the two lists able to disagree.
	//
	// Extension keys may appear here too, so a participant can say "refuse this
	// record if you cannot read my payload" using the same mechanism.
	Critical []string `json:"critical,omitempty"`

	ID string `json:"id"`

	// Kind says what this job is and therefore who can read Spec and
	// Checkpoint. "download" is the first one. A reader that does not know a
	// Kind must leave that job alone rather than guess at its contents.
	Kind string `json:"kind"`

	// Envelope says which schema Spec and Checkpoint follow and what may be
	// asked of a job of this Kind. It is the difference between leaving a
	// stranger's job alone and being able to act on it without ever opening it.
	// See envelope.go, which is also where the reason nothing in this package
	// resolves a schema identifier is written down.
	Envelope *Envelope `json:"envelope,omitempty"`

	State State `json:"state"`

	// Spec is the immutable description of the work, opaque to this package.
	// Written once at submission and never changed: a job whose definition can
	// move under a worker is not resumable by anyone else.
	Spec json.RawMessage `json:"spec"`

	// Checkpoint is what a SUCCESSOR needs in order to continue, opaque here
	// and written by whoever holds the lease.
	//
	// Temporal's activity heartbeat is the design being copied: a retried
	// activity is handed the dead worker's last heartbeat details, so the
	// successor resumes from a point the predecessor proved rather than from
	// the beginning. For a download this holds the verified prefix.
	Checkpoint json.RawMessage `json:"checkpoint,omitempty"`

	Progress   Progress    `json:"progress"`
	Lease      Lease       `json:"lease"`
	Delegation *Delegation `json:"delegation,omitempty"`

	// Requires names capabilities an implementation must have before it may
	// take this job — "survives_process_exit", for instance. Implementations
	// differ enormously and a facade that presents them as interchangeable
	// lies to the caller on the tier most people actually run.
	Requires []string `json:"requires,omitempty"`

	// Error is the last failure, kept so a human can see why a job stopped
	// without finding the log of a process that no longer exists.
	Error string `json:"error,omitempty"`

	// Intent is what somebody WANTS to happen, as against State, which is what
	// is happening. Absent means run. Anyone may write it; the owner honours it.
	Intent *Intent `json:"intent,omitempty"`

	// Extensions is data this layer does not understand, keyed by a name that
	// says who does.
	//
	// # Why this exists
	//
	// The record already had exactly one of these and it worked: Spec is opaque
	// and Kind is the name that says who can read it, which is what lets
	// download grow mirrors and chunk manifests without a schema change in
	// three languages. Everything OUTSIDE Spec had no such escape, so the
	// generic part of the record could only grow by a version bump — and a bump
	// is not a small thing: three implementations, three readable-version
	// lists, a conformance harness, and every older binary refusing records it
	// would in fact have handled correctly.
	//
	// This generalises the Kind/Spec trick to the rest of the record. A key
	// names a schema its writer defines; the value is opaque here, forever.
	//
	// # The rules, which are the contract rather than this implementation's habits
	//
	//  1. PRESERVE WHAT YOU DO NOT UNDERSTAND. A reader that drops an unknown
	//     extension on write silently destroys another participant's data, and
	//     the loss is invisible precisely because nobody here can read it. This
	//     is the rule that makes the mechanism worth having, and the one that is
	//     easiest to omit.
	//  2. Nothing generic may branch on a value. A reader that knows a key may
	//     do whatever it likes with that key's contents; a reader that does not
	//     must treat it as bytes to carry.
	//  3. Namespace the key, so two participants who never met do not collide:
	//     "nas.transfer/v1", not "transfer".
	//  4. Nothing REQUIRED to understand the job may live here. A stop request
	//     went in the record as Intent, deliberately, because every reader has
	//     to honour it. An extension is by definition optional to everyone who
	//     does not know it — so anything a stranger must obey is not one.
	Extensions map[string]json.RawMessage `json:"extensions,omitempty"`

	CreatedAt Timestamp `json:"created_at"`
	UpdatedAt Timestamp `json:"updated_at"`
}

// Wants reports the desired state, which is WantRun unless somebody said
// otherwise. Callers use this rather than testing Intent for nil, so that
// "nobody has asked for anything" and "somebody asked for it to run" are the
// same answer everywhere — including for the version 3 records that have no
// intent at all.
func (r *Record) Wants() Want {
	if r.Intent == nil || r.Intent.Want == "" {
		return WantRun
	}
	return r.Intent.Want
}

// Paused reports whether somebody has asked this job to stop and it has not
// finished. Sweeps use it: a paused job must not be adopted.
func (r *Record) Paused() bool {
	return r.Wants() == WantPause && !r.State.Terminal()
}

// Stranded reports whether this record's own state and intent leave work for a
// sweep. Written once and asked by every Store, because it was spelled twice and
// the second copy was already wrong.
//
// A TRANSFERRED job is not stranded, and the difference cost a NAS 313 MB:
// transferred is deliberately not terminal, so a sweep saw a finished,
// digest-proven job with a lapsed lease and fetched the whole thing again, then
// again thirty seconds later, forever. What it waits for is an acknowledgement
// and no amount of re-downloading produces one.
//
// A PAUSED job is not stranded either — it looks abandoned and is not, and
// adopting it would restart work seconds after a person stopped it. Unless
// nobody ever carried the pause out: an owner that honours one releases the
// lease and the record stops being RUNNING, so a record still RUNNING under
// nobody is an owner that died between the two. Skipping that one makes the
// state permanent, because nothing may claim the job and therefore nothing may
// pause, resume or cancel it either.
func (r *Record) Stranded() bool {
	if r.State == StateTransferred {
		return false
	}
	return !r.Paused() || r.State == StateRunning
}

var (
	ErrUnknownSchema = errors.New("job: unknown record schema")
	ErrInvalid       = errors.New("job: invalid record")
)

// Decode parses a record and refuses anything it cannot safely continue.
//
// This and DecodeProposal are the ONLY ways a record may enter this package. A
// refusal reachable from one entry point and not another is not a refusal: the
// critical-declaration mechanism lived here alone for a while, and the service
// binding — which used json.Unmarshal directly — carried records past it in both
// directions.
func Decode(b []byte) (*Record, error) {
	r, err := decodeInput(b, false)
	if err != nil {
		return nil, err
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return r, nil
}

// DecodeProposal parses work that has not been submitted yet.
//
// Every refusal Decode makes, minus Validate, because a proposal has no id and
// no content until a store fills them in — Submit does that and then validates.
// It is a second door onto the same guard, never a second guard.
func DecodeProposal(b []byte) (*Record, error) { return decodeRecord(b) }

func decodeRecord(b []byte) (*Record, error) {
	return decodeInput(b, true)
}

// decodeInput selects a generated structural profile. The frozen legacy feature
// mapping and current native validation remain this provider's responsibility.
func decodeInput(b []byte, proposal bool) (*Record, error) {
	header, err := input.DecodeLegacyHeader(b)
	var r *Record
	if err == nil {
		features, ok := legacySchemas[int(header.Schema)]
		if !ok {
			return nil, fmt.Errorf("%w: legacy schema %d", ErrUnknownSchema, header.Schema)
		}
		v, e := input.Decode(b)
		if e != nil {
			return nil, codecError(e)
		}
		r, e = fromInput(v)
		if e != nil {
			return nil, e
		}
		if len(r.Content) == 0 {
			r.Content = append([]string(nil), features...)
			r.Critical = nil
			for _, name := range features {
				if name != FeatureStep {
					r.Critical = append(r.Critical, name)
				}
			}
			if r.Delegation != nil {
				r.Content = append(r.Content, FeatureDelegation)
				r.Critical = append(r.Critical, FeatureDelegation)
			}
		}
	} else {
		var refusal *input.Refusal
		if !errors.As(err, &refusal) || refusal.Word != "missing_field" {
			return nil, codecError(err)
		}
		if proposal {
			v, e := input.Decode(b)
			if e != nil {
				return nil, codecError(e)
			}
			r, err = fromInput(v)
		} else {
			v, e := generatedDecode(b)
			if e != nil {
				r, err = decodeHistoricalTerminal(b, e)
			} else {
				r, err = fromGenerated(v)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if name, ok := Understands(r.Critical); !ok {
		return nil, fmt.Errorf("%w: requires %q", ErrUnknownSchema, name)
	}
	return r, nil
}

// Historical native writers could finish a base@1 record before terminal@1
// was named. Read that one omission through the existing structural profile;
// the public generated reader and every other derivation remain strict.
func decodeHistoricalTerminal(b []byte, original error) (*Record, error) {
	var refusal *rec.Refusal
	if !errors.As(original, &refusal) || refusal.Word != "content_mismatch" {
		return nil, codecError(original)
	}
	v, err := input.Decode(b)
	if err != nil {
		return nil, codecError(err)
	}
	if !State(v.State).Terminal() || contains(v.Content, FeatureTerminal) {
		return nil, codecError(original)
	}
	declared := v.Content
	v.Content = append(append([]string(nil), declared...), FeatureTerminal)
	// Prove that the omitted terminal declaration was the only mismatch.
	// Generated codecs retain duplicate/depth/type/critical and other content
	// refusals. No missing field or declaration is filled on this path.
	if _, err := rec.Decode(input.Encode(v)); err != nil {
		return nil, codecError(err)
	}
	v.Content = declared
	return fromInput(v)
}

func codecError(err error) error {
	var refusal *rec.Refusal
	if errors.As(err, &refusal) && refusal.Word == "unknown_critical" {
		return fmt.Errorf("%w: %w", ErrUnknownSchema, err)
	}
	return fmt.Errorf("%w: %w", ErrInvalid, err)
}

// Encode writes the record in the form every implementation agrees on:
// indented, with a trailing newline, so a human can read it and a diff is
// legible.
//
// This and EncodeProposal are the ONLY ways a record may leave this package.
func (r *Record) Encode() ([]byte, error) {
	if err := r.canonicalise(); err != nil {
		return nil, err
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return marshalRecord(r)
}

// EncodeProposal writes work that has not been submitted yet: the same bytes
// Encode would write, minus the checks on the id and content a store has not
// filled in. Decode's other half.
func (r *Record) EncodeProposal() ([]byte, error) {
	if err := r.canonicalise(); err != nil {
		return nil, err
	}
	return marshalRecord(r)
}

func (r *Record) canonicalise() error {
	// One spelling of one proven set, whoever wrote it and however they wrote
	// it. See canonicalCheckpoint.
	canonical, declares, err := canonicalCheckpoint(r.Checkpoint)
	if err != nil {
		return err
	}
	r.Checkpoint = canonical
	if declares && !contains(r.Content, FeatureRanges) {
		// The declaration follows the data. A record whose checkpoint names
		// ranges and whose content does not would send a reader looking in the
		// wrong place, and this is the one moment the two are both in hand.
		r.Content = append(r.Content, FeatureRanges)
	}
	// What is written describes what is actually here. A record read as legacy
	// and written back keeps its old shape otherwise, and an older reader would
	// be told it is safe to ignore fields it does not know.
	r.describe()
	return nil
}

// marshalJSON converts caller-supplied native payload values for SetSpec and
// SetCheckpoint. Record serialization uses the generated codec. The encoder's
// owned-string escaping and RawMessage token preservation stay separate, as
// JOB-J6/J7 require; no finished-document escape rewrite is applied.
func marshalJSON(v any, indent string) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", indent)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// marshalCompact is the form an opaque payload is held in: marshalJSON without
// the indent, and without the trailing newline an Encoder always writes.
// A json.RawMessage keeps its token spelling (JOB-J7/J8): only whitespace
// outside strings is removed, since newer encoding/json releases escape
// U+2028 and U+2029 inside a raw message.
func marshalCompact(v any) ([]byte, error) {
	if raw, ok := v.(json.RawMessage); ok && json.Valid(raw) {
		return compactRaw(raw), nil
	}
	b, err := marshalJSON(v, "")
	if err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b, []byte("\n")), nil
}

// compactRaw drops insignificant whitespace from valid JSON and leaves every
// token byte as written.
func compactRaw(raw []byte) []byte {
	out := make([]byte, 0, len(raw))
	inString, escaped := false, false
	for _, c := range raw {
		switch {
		case inString:
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
		case c == '"':
			inString = true
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			continue
		}
		out = append(out, c)
	}
	return out
}

func marshalRecord(r *Record) ([]byte, error) {
	v, err := toGenerated(r)
	if err != nil {
		return nil, err
	}
	b := rec.Encode(v)
	// Generated writers encode typed values; their shared reader supplies the
	// grammar/width check for caller-created native values before bytes leave.
	if _, err := generatedDecode(b); err != nil {
		return nil, codecError(err)
	}
	return b, nil
}

// The generated profile's whole-document depth budget, also used by native
// boundary controls. Grammar enforcement belongs to the generated reader.
const depthLimit = 64

// Validate opaque values with the same generated grammar used by the record.
// Wrapping adds the record object's depth, preserving the whole-record budget.
func refuseDuplicateNames(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	wrapped := append([]byte(`{"value":`), b...)
	wrapped = append(wrapped, '}')
	if _, err := input.DecodePayload(wrapped); err != nil {
		return codecError(err)
	}
	return nil
}

func (r *Record) Validate() error {
	if len(r.Content) == 0 {
		return fmt.Errorf("%w: a record must say what it contains", ErrInvalid)
	}
	// [JOB-D10] fixes the order: a name the table marks never-critical leaves
	// the list first, and only what is left is judged unreadable [JOB-D1] or
	// undeclared [JOB-D8]. Stripping first is what stops a writer that wrongly
	// marked an advisory feature from refusing a record this reader can act on.
	marked := make([]string, 0, len(r.Critical))
	for _, name := range r.Critical {
		if !neverCritical[name] {
			marked = append(marked, name)
		}
	}
	if name, ok := Understands(marked); !ok {
		return fmt.Errorf("%w: requires %q", ErrUnknownSchema, name)
	}
	for _, name := range marked {
		if !contains(r.Content, name) {
			return fmt.Errorf("%w: %q is marked critical and content does not carry it", ErrInvalid, name)
		}
	}
	if r.Intent != nil && !r.Intent.Want.Valid() {
		// An unrecognised want is refused rather than treated as run. Guessing
		// here would mean carrying on with a job somebody asked to stop, using a
		// word this implementation is too old to know.
		return fmt.Errorf("%w: intent %q", ErrInvalid, r.Intent.Want)
	}
	if strings.TrimSpace(r.ID) == "" {
		return fmt.Errorf("%w: id is required", ErrInvalid)
	}
	if strings.TrimSpace(r.Kind) == "" {
		return fmt.Errorf("%w: kind is required — an opaque spec nobody can identify is unusable", ErrInvalid)
	}
	if !r.State.Valid() {
		return fmt.Errorf("%w: state %q", ErrInvalid, r.State)
	}
	if r.Envelope != nil {
		if err := r.Envelope.validate(); err != nil {
			return err
		}
	}
	// A nil spec marshals to the four bytes "null", which is valid JSON, so a
	// record that one binding refuses arrives over a transport looking legal.
	// Absent and null are the same absence and both are refused here, which is
	// the only place every binding passes through.
	if len(r.Spec) == 0 || !json.Valid(r.Spec) || string(bytes.TrimSpace(r.Spec)) == "null" {
		return fmt.Errorf("%w: spec must be present and valid JSON", ErrInvalid)
	}
	if err := refuseDuplicateNames(r.Spec); err != nil {
		return fmt.Errorf("%w (spec)", err)
	}
	if len(r.Checkpoint) > 0 && !json.Valid(r.Checkpoint) {
		return fmt.Errorf("%w: checkpoint is not valid JSON", ErrInvalid)
	}
	if err := refuseDuplicateNames(r.Checkpoint); err != nil {
		return fmt.Errorf("%w (checkpoint)", err)
	}
	if r.Progress.Done < 0 || r.Progress.Total < 0 {
		return fmt.Errorf("%w: progress cannot be negative", ErrInvalid)
	}
	for name, raw := range r.Extensions {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("%w: an extension needs a name saying who understands it", ErrInvalid)
		}
		if len(raw) == 0 || !json.Valid(raw) {
			return fmt.Errorf("%w: extension %q is not valid JSON", ErrInvalid, name)
		}
		if err := refuseDuplicateNames(raw); err != nil {
			return fmt.Errorf("%w (extension %q)", err, name)
		}
	}
	if err := r.validateTree(); err != nil {
		return err
	}
	if st := r.Progress.Step; st != nil {
		// A step with no name tells a person nothing, which is the only thing a
		// step is for.
		if strings.TrimSpace(st.Name) == "" {
			return fmt.Errorf("%w: a step needs a name", ErrInvalid)
		}
		if st.Ordinal < 1 {
			return fmt.Errorf("%w: step ordinal counts from one, got %d", ErrInvalid, st.Ordinal)
		}
		if st.Of > 0 && st.Ordinal > st.Of {
			return fmt.Errorf("%w: step %d of %d", ErrInvalid, st.Ordinal, st.Of)
		}
		if st.Done < 0 || st.Total < 0 {
			return fmt.Errorf("%w: step progress cannot be negative", ErrInvalid)
		}
	}
	if d := r.Delegation; d != nil {
		if strings.TrimSpace(d.System) == "" || strings.TrimSpace(d.ExternalID) == "" {
			return fmt.Errorf("%w: delegation needs both a system and an external id", ErrInvalid)
		}
	}
	if rc := r.Lease.Recall; rc != nil {
		if strings.TrimSpace(rc.Reason) == "" {
			return fmt.Errorf("%w: a recall needs a reason the holder can act on", ErrInvalid)
		}
		if rc.Until.IsZero() {
			return fmt.Errorf("%w: a recall needs a deadline", ErrInvalid)
		}
	}
	return nil
}

// Delegated reports whether something outside this process is doing the work.
// A caller that finds this true must not start working itself: the external
// system does not participate in the lease, so two workers is exactly the
// damage the lease exists to prevent.
func (r *Record) Delegated() bool { return r.Delegation != nil }

// DecodeSpec unmarshals the opaque spec into v. Callers check Kind first.
func (r *Record) DecodeSpec(v any) error {
	if len(r.Spec) == 0 {
		return fmt.Errorf("%w: no spec", ErrInvalid)
	}
	return json.Unmarshal(r.Spec, v)
}

// DecodeCheckpoint unmarshals the opaque checkpoint into v. A job that has never
// checkpointed leaves v untouched and returns nil, because "no checkpoint" is
// the normal state of a job that has not started, not an error.
func (r *Record) DecodeCheckpoint(v any) error {
	if len(r.Checkpoint) == 0 {
		return nil
	}
	return json.Unmarshal(r.Checkpoint, v)
}

// SetSpec stores v as the opaque spec.
func (r *Record) SetSpec(v any) error {
	b, err := marshalCompact(v)
	if err != nil {
		return err
	}
	r.Spec = b
	return nil
}

// SetCheckpoint stores v as the opaque checkpoint.
func (r *Record) SetCheckpoint(v any) error {
	b, err := marshalCompact(v)
	if err != nil {
		return err
	}
	r.Checkpoint = b
	return nil
}

// describe fills in Content and Critical from what this record actually
// carries.
//
// Derived rather than remembered, so the declaration cannot drift from the
// data. A record that gained an intent since it was last written says so on the
// next write without anybody remembering to update a list.
//
// Caller-declared criticals are preserved: an extension's writer may have said
// "refuse this record if you cannot read my payload", and this layer is not
// entitled to downgrade that.
func (r *Record) describe() {
	content := []string{FeatureBase}
	critical := []string{FeatureBase}

	if r.Intent != nil {
		content = append(content, FeatureIntent)
		critical = append(critical, FeatureIntent)
	}
	if r.Delegation != nil {
		content = append(content, FeatureDelegation)
		critical = append(critical, FeatureDelegation)
	}
	if r.Envelope != nil {
		content = append(content, FeatureEnvelope)
		critical = append(critical, FeatureEnvelope)
	}
	// Advisory, and deliberately not added to critical: a reader that ignores a
	// step is correct about everything that matters.
	if r.Progress.Step != nil {
		content = append(content, FeatureStep)
	}
	if r.State.Terminal() {
		content = append(content, FeatureTerminal)
		critical = append(critical, FeatureTerminal)
	}
	if r.Lease.Recall != nil {
		content = append(content, FeatureRecall)
		critical = append(critical, FeatureRecall)
	}

	// A feature this layer declares but cannot derive, because what it describes
	// lives inside the checkpoint and a checkpoint is opaque here. Rediscovering
	// it would mean reading one, so the declaration is carried instead — the
	// same treatment an unknown extension gets. Sorted, and placed here rather
	// than among the extension names, so all three implementations put it in the
	// same slot. See carried in ranges.go.
	var carriedHere []string
	for _, name := range r.Content {
		if carried[name] && !contains(carriedHere, name) {
			carriedHere = append(carriedHere, name)
		}
	}
	sort.Strings(carriedHere)
	content = append(content, carriedHere...)

	// Extensions are content too, named by the key that says who understands
	// them. Sorted, because a map has no order and this output is compared byte
	// for byte against two other implementations.
	names := make([]string, 0, len(r.Extensions))
	for name := range r.Extensions {
		names = append(names, name)
	}
	sort.Strings(names)
	content = append(content, names...)

	// Whatever the caller marked critical that this layer did not derive — an
	// extension, or a feature a newer writer knows about — stays marked.
	//
	// Except the features whose own definition says a reader ignoring them is
	// still correct. Marking one of those critical tells a stranger to refuse
	// the job over a decoration, and this layer will not relay that however it
	// arrived. See neverCritical in ranges.go.
	for _, name := range r.Critical {
		if neverCritical[name] {
			continue
		}
		if !contains(critical, name) && contains(content, name) {
			critical = append(critical, name)
		}
	}

	r.Content = content
	r.Critical = critical
}

func contains(list []string, want string) bool {
	for _, x := range list {
		if x == want {
			return true
		}
	}
	return false
}

// These adapters translate native values. All JSON grammar is generated from
// job.thrift and the provider's frozen input profiles.
func wireTime(t Timestamp) string { return timestampwire.FormatTimestamp(t.Time) }
func nativeTime(s string) (Timestamp, error) {
	if s == "" {
		return Timestamp{}, nil
	}
	// The shared timestamp grammar permits lowercase RFC3339 separators.
	// Go's native parser requires their uppercase spelling; grammar was already
	// checked by the generated input codec before this value conversion.
	t, err := time.Parse(time.RFC3339Nano, strings.ToUpper(s))
	if err != nil {
		return Timestamp{}, fmt.Errorf("%w: timestamp: %v", ErrInvalid, err)
	}
	return Timestamp{t.UTC()}, nil
}

func toGenerated(r *Record) (*rec.Record, error) {
	v := &rec.Record{Content: r.Content, Critical: r.Critical, ID: r.ID, Kind: r.Kind, State: string(r.State), Spec: rec.Raw(r.Spec), Checkpoint: rec.Raw(r.Checkpoint), Requires: r.Requires, Error: r.Error, CreatedAt: wireTime(r.CreatedAt), UpdatedAt: wireTime(r.UpdatedAt)}
	if r.Envelope != nil {
		v.Envelope = &rec.Envelope{Schema: r.Envelope.Schema, Actions: r.Envelope.Actions}
	}
	v.Progress = rec.Progress{Done: r.Progress.Done, Total: r.Progress.Total, UpdatedAt: wireTime(r.Progress.UpdatedAt)}
	if s := r.Progress.Step; s != nil {
		if s.Ordinal < math.MinInt32 || s.Ordinal > math.MaxInt32 || s.Of < math.MinInt32 || s.Of > math.MaxInt32 {
			return nil, fmt.Errorf("%w: step ordinal/of exceeds i32", ErrInvalid)
		}
		v.Progress.Step = &rec.Step{Name: s.Name, Ordinal: int32(s.Ordinal), Of: int32(s.Of), Done: s.Done, Total: s.Total}
	}
	v.Lease = rec.Lease{Owner: r.Lease.Owner, Epoch: r.Lease.Epoch, ExpiresAt: wireTime(r.Lease.ExpiresAt)}
	if x := r.Lease.Recall; x != nil {
		v.Lease.Recall = &rec.Recall{Reason: x.Reason, By: x.By, At: wireTime(x.At), Until: wireTime(x.Until)}
	}
	if x := r.Delegation; x != nil {
		v.Delegation = &rec.Delegation{System: x.System, ExternalID: x.ExternalID, Delivered: x.Delivered}
	}
	if x := r.Intent; x != nil {
		v.Intent = &rec.Intent{Want: string(x.Want), By: x.By, At: wireTime(x.At)}
	}
	if r.Extensions != nil {
		v.Extensions = make(map[string]rec.Raw, len(r.Extensions))
		for k, b := range r.Extensions {
			v.Extensions[k] = rec.Raw(b)
		}
	}
	return v, nil
}

func fromGenerated(v *rec.Record) (*Record, error) {
	r := &Record{Content: v.Content, Critical: v.Critical, ID: v.ID, Kind: v.Kind, State: State(v.State), Spec: json.RawMessage(v.Spec), Checkpoint: json.RawMessage(v.Checkpoint), Requires: v.Requires, Error: v.Error}
	var err error
	if r.CreatedAt, err = nativeTime(v.CreatedAt); err != nil {
		return nil, err
	}
	if r.UpdatedAt, err = nativeTime(v.UpdatedAt); err != nil {
		return nil, err
	}
	if v.Envelope != nil {
		r.Envelope = &Envelope{Schema: v.Envelope.Schema, Actions: v.Envelope.Actions}
	}
	r.Progress = Progress{Done: v.Progress.Done, Total: v.Progress.Total}
	if r.Progress.UpdatedAt, err = nativeTime(v.Progress.UpdatedAt); err != nil {
		return nil, err
	}
	if x := v.Progress.Step; x != nil {
		r.Progress.Step = &Step{Name: x.Name, Ordinal: int(x.Ordinal), Of: int(x.Of), Done: x.Done, Total: x.Total}
	}
	r.Lease = Lease{Owner: v.Lease.Owner, Epoch: v.Lease.Epoch}
	if r.Lease.ExpiresAt, err = nativeTime(v.Lease.ExpiresAt); err != nil {
		return nil, err
	}
	if x := v.Lease.Recall; x != nil {
		y := &Recall{Reason: x.Reason, By: x.By}
		if y.At, err = nativeTime(x.At); err != nil {
			return nil, err
		}
		if y.Until, err = nativeTime(x.Until); err != nil {
			return nil, err
		}
		r.Lease.Recall = y
	}
	if x := v.Delegation; x != nil {
		r.Delegation = &Delegation{System: x.System, ExternalID: x.ExternalID, Delivered: x.Delivered}
	}
	if x := v.Intent; x != nil {
		y := &Intent{Want: Want(x.Want), By: x.By}
		if y.At, err = nativeTime(x.At); err != nil {
			return nil, err
		}
		r.Intent = y
	}
	if v.Extensions != nil {
		r.Extensions = make(map[string]json.RawMessage, len(v.Extensions))
		for k, b := range v.Extensions {
			r.Extensions[k] = json.RawMessage(b)
		}
	}
	return r, nil
}

func fromInput(v *input.InputRecord) (*Record, error) {
	current := &rec.Record{Content: v.Content, Critical: v.Critical, ID: v.ID, Kind: v.Kind, Envelope: v.Envelope, State: v.State, Spec: rec.Raw(v.Spec), Checkpoint: rec.Raw(v.Checkpoint), Delegation: v.Delegation, Requires: v.Requires, Error: v.Error, Intent: v.Intent, CreatedAt: v.CreatedAt, UpdatedAt: v.UpdatedAt}
	if v.Progress != nil {
		current.Progress = *v.Progress
	}
	if v.Lease != nil {
		current.Lease = *v.Lease
	}
	if v.Extensions != nil {
		current.Extensions = make(map[string]rec.Raw, len(v.Extensions))
		for k, b := range v.Extensions {
			current.Extensions[k] = rec.Raw(b)
		}
	}
	return fromGenerated(current)
}
