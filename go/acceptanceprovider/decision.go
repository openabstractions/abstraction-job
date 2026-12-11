package acceptanceprovider

// The acceptance decisions of JOB-A3, A4, A7, A9 and A12. They moved here from
// the acceptance package in 0.9.0 (decisions/RULINGS-2026-11-24-generated-only-3.md,
// 1 and 10): the provider decides, and a client sends and reads the result.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Evidence is supplied only by an authorized owner transaction, never decoded
// from client claims. This decision helper neither stores evidence nor submits
// effects. A provider must implement the atomicity and fencing in JOB-A3/A4.
type Evidence struct {
	CallerScope      string
	Identity         api.RequestIdentity
	Arguments        *api.Submission
	Receipt          *api.Receipt
	HistoryAvailable bool
	HistoryExpired   bool
	// SealedNonAcceptance means no acceptance occurred AND every delayed request
	// for this identity is fenced. Empty lookup alone must never set this bit.
	SealedNonAcceptance bool
	// DecisionUnavailable means a required service-owned policy decision could
	// not be obtained, so no evidence was consulted or written [JOB-A9].
	DecisionUnavailable bool
}

func validIdentity(v api.RequestIdentity) bool {
	return v.Key != "" && v.HistoryEpoch != "" && v.Attempt >= 0
}

// AttemptEvidence is trusted owner evidence for the attempt immediately before
// a requested attempt, under the same authenticated scope, key and epoch
// [JOB-A7]. It is consulted only when the requested attempt has no journal.
type AttemptEvidence struct {
	// Previous is "absent", "sealed" or "accepted". Other values are contradictory.
	Previous string
	// State is the accepted previous attempt's operation state, empty when unavailable.
	State string
	// LatestAccepted holds the arguments of the latest accepted earlier attempt.
	LatestAccepted *api.Submission
}

// AttemptEligibility decides whether id may be accepted or sealed. An empty
// outcome means eligible. A nonempty outcome must be returned without writing
// acceptance or seal evidence for id, so a later presentation can succeed.
func AttemptEligibility(id api.RequestIdentity, submitted *api.Submission, e AttemptEvidence) api.AcceptanceResult {
	refuse := func(outcome api.AcceptanceOutcome, reason string) api.AcceptanceResult {
		return api.AcceptanceResult{Outcome: outcome, Reason: reason}
	}
	if id.Attempt < 0 {
		return refuse(api.AcceptanceOutcomeInvalid, "attempt must be nonnegative")
	}
	if id.Attempt == 0 {
		return api.AcceptanceResult{}
	}
	switch e.Previous {
	case "absent":
		return refuse(api.AcceptanceOutcomeInvalid, "previous attempt absent")
	case "sealed":
	case "accepted":
		switch e.State {
		case "failed":
		case "":
			return refuse(api.AcceptanceOutcomeUnknown, "previous attempt state unavailable")
		case "pending", "running", "transferred", "complete", "cancelled":
			return refuse(api.AcceptanceOutcomeInvalid, "previous attempt has not failed terminally")
		default:
			return refuse(api.AcceptanceOutcomeUnknown, "contradictory previous attempt state")
		}
	default:
		return refuse(api.AcceptanceOutcomeUnknown, "contradictory previous attempt evidence")
	}
	if submitted == nil {
		return api.AcceptanceResult{}
	}
	if e.LatestAccepted == nil {
		if e.Previous == "accepted" {
			return refuse(api.AcceptanceOutcomeUnknown, "previous attempt arguments unavailable")
		}
		return api.AcceptanceResult{}
	}
	if !sameArguments(*submitted, *e.LatestAccepted) {
		return refuse(api.AcceptanceOutcomeKeyConflict, "retry arguments differ from the accepted attempt")
	}
	return api.AcceptanceResult{}
}

func guaranteeSet(v []string) ([]string, error) {
	out := slices.Clone(v)
	slices.Sort(out)
	for i, s := range out {
		if s == "" || i > 0 && s == out[i-1] {
			return nil, fmt.Errorf("empty or duplicate guarantee")
		}
	}
	return out, nil
}

// ValidateSubmission checks meaning the generated structural codec cannot.
func ValidateSubmission(v api.Submission) error {
	if !validIdentity(v.Identity) || v.Kind == "" {
		return fmt.Errorf("identity and kind required")
	}
	if _, err := NormalizeLabel(v.Label); err != nil {
		return err
	}
	_, err := guaranteeSet(v.RequiredGuarantees)
	return err
}

// MaxExtensionValueBytes is the largest submission extension value, encoded
// [JOB-A20].
const MaxExtensionValueBytes = 1024

// The count and name bounds of JOB-A20, which the generated codec also checks
// on the wire. An in-process caller reaches the provider without the codec.
const (
	maxSubmitExtensions   = 8
	maxExtensionNameBytes = 128
)

// validExtensions checks a submission's extensions against the JOB-A20
// bounds: at most maxSubmitExtensions names of 1 to maxExtensionNameBytes
// bytes with no control character, each naming one JSON value of at most
// MaxExtensionValueBytes bytes.
func validExtensions(extensions map[string]api.Raw) error {
	if len(extensions) > maxSubmitExtensions {
		return fmt.Errorf("more than %d submission extensions", maxSubmitExtensions)
	}
	for name, value := range extensions {
		if name == "" || len(name) > maxExtensionNameBytes || !utf8.ValidString(name) {
			return fmt.Errorf("a submission extension name is 1 to %d bytes of UTF-8", maxExtensionNameBytes)
		}
		for _, r := range name {
			if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
				return fmt.Errorf("a submission extension name holds a control character")
			}
		}
		if len(value) > MaxExtensionValueBytes {
			return fmt.Errorf("submission extension %q exceeds %d bytes", name, MaxExtensionValueBytes)
		}
		if !json.Valid([]byte(value)) {
			return fmt.Errorf("submission extension %q is not one JSON value", name)
		}
	}
	return nil
}

// MaxLabelBytes is the largest display label in UTF-8 bytes [JOB-A12].
const MaxLabelBytes = 256

// NormalizeLabel trims a display label and checks its limits [JOB-A12]. The
// result is empty when the label is absent. A label that is not valid UTF-8,
// is longer than MaxLabelBytes after trimming, or holds a code point below
// U+0020, U+007F, U+2028 or U+2029 is refused.
func NormalizeLabel(label string) (string, error) {
	if !utf8.ValidString(label) {
		return "", fmt.Errorf("label is not valid UTF-8")
	}
	label = strings.TrimSpace(label)
	if len(label) > MaxLabelBytes {
		return "", fmt.Errorf("label exceeds %d bytes", MaxLabelBytes)
	}
	for _, r := range label {
		if r < 0x20 || r == 0x7f || r == 0x2028 || r == 0x2029 {
			return "", fmt.Errorf("label must be one line of printable text")
		}
	}
	return label, nil
}

func sameArguments(a, b api.Submission) bool {
	x, ex := guaranteeSet(a.RequiredGuarantees)
	y, ey := guaranteeSet(b.RequiredGuarantees)
	return ex == nil && ey == nil && a.Kind == b.Kind && bytes.Equal(a.Spec, b.Spec) && slices.Equal(x, y)
}

// ReconcileEvidence computes only what retained, authorized evidence proves.
// submitted may be nil for reconciliation after the receipt was lost. The caller
// scope comes from authentication; identity strings are never authority.
func ReconcileEvidence(callerScope, owner string, id api.RequestIdentity, submitted *api.Submission, e Evidence) api.AcceptanceResult {
	result := func(outcome api.AcceptanceOutcome, reason string) api.AcceptanceResult {
		return api.AcceptanceResult{Outcome: outcome, Reason: reason}
	}
	if callerScope == "" || callerScope != e.CallerScope {
		return result(api.AcceptanceOutcomeForbidden, "authenticated scope unavailable or not authorized")
	}
	if e.DecisionUnavailable {
		return result(api.AcceptanceOutcomeUnavailable, "policy decision unavailable; the same identity may be presented again")
	}
	if !validIdentity(id) || owner == "" {
		return result(api.AcceptanceOutcomeInvalid, "identity and owner required")
	}
	if submitted != nil && (ValidateSubmission(*submitted) != nil || submitted.Identity != id) {
		return result(api.AcceptanceOutcomeInvalid, "invalid submission")
	}
	if e.Identity != id || !e.HistoryAvailable || e.HistoryExpired {
		return result(api.AcceptanceOutcomeUnknown, "history unavailable or expired")
	}
	if e.Receipt != nil {
		if e.SealedNonAcceptance {
			return result(api.AcceptanceOutcomeUnknown, "contradictory owner evidence")
		}
		r := *e.Receipt
		r.AcceptedGuarantees = slices.Clone(r.AcceptedGuarantees)
		v := api.AcceptanceResult{Outcome: api.AcceptanceOutcomeAccepted, Receipt: &r, Reason: "original acceptance"}
		if api.ValidateResult(v, id, owner) != nil {
			return result(api.AcceptanceOutcomeUnknown, "invalid owner receipt")
		}
		if e.Arguments != nil {
			if e.Arguments.Identity != id || ValidateSubmission(*e.Arguments) != nil {
				return result(api.AcceptanceOutcomeUnknown, "invalid retained arguments")
			}
			for _, g := range e.Arguments.RequiredGuarantees {
				if !slices.Contains(r.AcceptedGuarantees, g) {
					return result(api.AcceptanceOutcomeUnknown, "receipt weakens required guarantees")
				}
			}
		}
		if submitted != nil {
			if e.Arguments == nil {
				return result(api.AcceptanceOutcomeUnknown, "argument evidence unavailable")
			}
			if !sameArguments(*submitted, *e.Arguments) {
				return result(api.AcceptanceOutcomeKeyConflict, "identity reused with different arguments")
			}
		}
		return v
	}
	if e.SealedNonAcceptance {
		return result(api.AcceptanceOutcomeDefinitelyNotAccepted, "identity sealed against acceptance")
	}
	return result(api.AcceptanceOutcomeUnknown, "no authoritative sealed acceptance history")
}
