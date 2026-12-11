package acceptanceprovider

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// freshResolution is whether a result is the one sealed negative outcome that
// lets a caller resolve the work afresh.
func freshResolution(v api.AcceptanceResult) bool {
	return v.Outcome == api.AcceptanceOutcomeDefinitelyNotAccepted && v.Receipt == nil
}

// This is a protocol fixture with retained evidence, not a durable provider.
type acceptanceFixture struct {
	evidence                   Evidence
	submissions, cancellations int
}

func (f *acceptanceFixture) GetHistoryWindow() (api.HistoryWindow, error) {
	return api.HistoryWindow{LogicalOwner: "owner", HistoryEpoch: "epoch", MinimumRetentionMs: 60000}, nil
}
func (f *acceptanceFixture) Submit(s api.Submission) (api.AcceptanceResult, error) {
	f.submissions++
	return ReconcileEvidence("caller", "owner", s.Identity, &s, f.evidence), nil
}
func (f *acceptanceFixture) Reconcile(id api.RequestIdentity) (api.AcceptanceResult, error) {
	return ReconcileEvidence("caller", "owner", id, nil, f.evidence), nil
}
func (f *acceptanceFixture) CancelWork(id api.RequestIdentity) (api.CancellationResult, error) {
	f.cancellations++
	return api.CancellationResult{Outcome: api.CancellationOutcomeRequested}, nil
}

type loseReply struct {
	dispatcher *api.RecoverableAcceptanceDispatcher
	lost       bool
}

func (l *loseReply) ExchangeFrame(frame []byte) ([]byte, error) {
	reply, err := l.dispatcher.ExchangeFrame(frame)
	if !l.lost {
		l.lost = true
		return nil, errors.New("reply lost after handler returned")
	}
	return reply, err
}

func TestLostReplyThroughGeneratedService(t *testing.T) {
	id := api.RequestIdentity{Key: "saved-before-send", HistoryEpoch: "epoch"}
	args := api.Submission{Identity: id, Kind: "download", Spec: []byte("opaque"), RequiredGuarantees: []string{"reconcile@1"}}
	f := &acceptanceFixture{evidence: Evidence{CallerScope: "caller", Identity: id, Arguments: &args, HistoryAvailable: true, Receipt: &api.Receipt{Identity: id, LogicalOwner: "owner", OperationID: "original-operation", AcceptedGuarantees: []string{"reconcile@1"}, HistoryRetentionMs: 60000}}}
	transport := &loseReply{dispatcher: &api.RecoverableAcceptanceDispatcher{Handler: f}}
	client := api.NewRecoverableAcceptanceClient(transport)
	if _, err := client.Submit(args); err == nil {
		t.Fatal("expected lost reply")
	}
	// A new client models reconnect/restart with the retained pre-send identity.
	client = api.NewRecoverableAcceptanceClient(transport)
	got, err := client.Reconcile(id)
	if err != nil || got.Receipt == nil || got.Receipt.OperationID != "original-operation" {
		t.Fatalf("recovery: %+v %v", got, err)
	}
	if f.submissions != 1 || f.cancellations != 0 {
		t.Fatal("reconciliation submitted or cancelled work")
	}
	cancelled, err := client.CancelWork(id)
	if err != nil || cancelled.Outcome.String() != "requested" || f.cancellations != 1 {
		t.Fatalf("explicit cancel: %+v %v", cancelled, err)
	}
}

func TestAttemptCorpus(t *testing.T) {
	data, err := os.ReadFile("../../testdata/attempts.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Previous, State, Changed, Want string
		LatestAccepted                       string `json:"latest_accepted"`
		Attempt                              int64
		Submit                               bool
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("empty attempt corpus")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			id := api.RequestIdentity{Key: "stable-key", HistoryEpoch: "owner-epoch-1", Attempt: c.Attempt}
			earlier := api.Submission{Identity: api.RequestIdentity{Key: "stable-key", HistoryEpoch: "owner-epoch-1"}, Kind: "download", Spec: []byte(`{"source":"artifact"}`), RequiredGuarantees: []string{"caller-exit@1", "reconcile@1"}}
			e := AttemptEvidence{Previous: c.Previous, State: c.State}
			if c.Previous == "accepted" || c.LatestAccepted != "" {
				e.LatestAccepted = &earlier
			}
			submission := earlier
			submission.Identity = id
			switch c.Changed {
			case "spec":
				submission.Spec = []byte(`{"source":"other"}`)
			case "kind":
				submission.Kind = "other"
			case "guarantees":
				submission.RequiredGuarantees = []string{"reconcile@1"}
			case "evidence":
				e.LatestAccepted = nil
			}
			var submitted *api.Submission
			if c.Submit {
				submitted = &submission
			}
			got := AttemptEligibility(id, submitted, e)
			want := c.Want
			if want == "eligible" {
				want = ""
			}
			if got.Outcome.String() != want || got.Receipt != nil {
				t.Fatalf("got %+v; want %s", got, c.Want)
			}
			if got.Outcome != 0 && c.Attempt >= 0 {
				if err := api.ValidateResult(got, id, "owner-1"); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
	// A retried identity is distinct from its earlier attempt in receipts.
	first := api.RequestIdentity{Key: "k", HistoryEpoch: "e"}
	retry := api.RequestIdentity{Key: "k", HistoryEpoch: "e", Attempt: 1}
	receipt := api.AcceptanceResult{Outcome: api.AcceptanceOutcomeAccepted, Receipt: &api.Receipt{Identity: first, LogicalOwner: "o", OperationID: "op", HistoryRetentionMs: 1}}
	if api.ValidateResult(receipt, retry, "o") == nil {
		t.Fatal("earlier attempt receipt validated for a retry")
	}
	if ValidateSubmission(api.Submission{Identity: api.RequestIdentity{Key: "k", HistoryEpoch: "e", Attempt: -1}, Kind: "download"}) == nil {
		t.Fatal("negative attempt accepted")
	}
}

func TestAcceptanceCorpus(t *testing.T) {
	data, err := os.ReadFile("../../testdata/acceptance.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Want, Changed                                       string
		History, Expired, Receipt, Sealed, Submit, Reorder, Fresh bool
		CancelWait                                                bool `json:"cancel_wait"`
		DecisionUnavailable                                       bool `json:"decision_unavailable"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			id := api.RequestIdentity{Key: "stable-key", HistoryEpoch: "owner-epoch-1"}
			args := api.Submission{Identity: id, Kind: "download", Spec: []byte(`{"source":"artifact"}`), RequiredGuarantees: []string{"caller-exit@1", "reconcile@1"}}
			e := Evidence{CallerScope: "authenticated-alice", Identity: id, Arguments: &args, HistoryAvailable: c.History, HistoryExpired: c.Expired, SealedNonAcceptance: c.Sealed, DecisionUnavailable: c.DecisionUnavailable}
			if c.Receipt {
				e.Receipt = &api.Receipt{Identity: id, LogicalOwner: "owner-1", OperationID: "operation-1", AcceptedGuarantees: []string{"caller-exit@1", "reconcile@1"}, HistoryRetentionMs: 60000}
			}
			caller, owner := "authenticated-alice", "owner-1"
			submission := args
			if c.Reorder {
				submission.RequiredGuarantees = []string{"reconcile@1", "caller-exit@1"}
			}
			switch c.Changed {
			case "spec":
				submission.Spec = []byte(`{"source":"other"}`)
			case "kind":
				submission.Kind = "other"
			case "guarantees":
				submission.RequiredGuarantees = []string{"reconcile@1"}
			case "identity":
				id.Key = "lost-key-replacement"
			case "caller":
				caller = "authenticated-bob"
			case "owner":
				owner = "owner-2"
			}
			var submitted *api.Submission
			if c.Submit {
				submitted = &submission
			}
			if c.CancelWait {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if ctx.Err() == nil {
					t.Fatal("wait still active")
				}
			}
			got := ReconcileEvidence(caller, owner, id, submitted, e)
			if got.Outcome.String() != c.Want || freshResolution(got) != c.Fresh {
				t.Fatalf("got %+v fresh=%v; want %s fresh=%v", got, freshResolution(got), c.Want, c.Fresh)
			}
			if err := api.ValidateResult(got, id, owner); err != nil {
				t.Fatal(err)
			}
			// Exercise the generated document codec on every semantic result.
			round, err := api.Decode(api.Encode(&got))
			if err != nil || round.Outcome != got.Outcome {
				t.Fatalf("generated roundtrip: %+v %v", round, err)
			}
			if got.Receipt != nil {
				if got.Receipt.OperationID != "operation-1" {
					t.Fatal("duplicate operation")
				}
				got.Receipt.AcceptedGuarantees[0] = "mutated"
				if e.Receipt.AcceptedGuarantees[0] == "mutated" {
					t.Fatal("shared owner evidence escaped")
				}
			}
		})
	}
}

func TestSubmissionValidation(t *testing.T) {
	id := api.RequestIdentity{Key: "key", HistoryEpoch: "epoch"}
	if ValidateSubmission(api.Submission{Identity: id, Kind: "download", RequiredGuarantees: []string{"same", "same"}}) == nil {
		t.Fatal("duplicate guarantees accepted")
	}
}

func TestReconcileValidatesRetainedArgumentsWithoutResubmission(t *testing.T) {
	id := api.RequestIdentity{Key: "key", HistoryEpoch: "epoch"}
	for _, name := range []string{"missing-guarantee", "wrong-identity", "empty-kind", "duplicate-guarantee", "arguments-absent"} {
		t.Run(name, func(t *testing.T) {
			original := api.Submission{Identity: id, Kind: "download", RequiredGuarantees: []string{"durable@1"}}
			retained := original
			e := Evidence{CallerScope: "caller", Identity: id, HistoryAvailable: true, Arguments: &retained,
				Receipt: &api.Receipt{Identity: id, LogicalOwner: "owner", OperationID: "operation", AcceptedGuarantees: []string{"durable@1"}, HistoryRetentionMs: 1000}}
			switch name {
			case "missing-guarantee":
				e.Receipt.AcceptedGuarantees = nil
			case "wrong-identity":
				retained.Identity.Key = "different"
			case "empty-kind":
				retained.Kind = ""
			case "duplicate-guarantee":
				retained.RequiredGuarantees = []string{"durable@1", "durable@1"}
			case "arguments-absent":
				e.Arguments = nil
			}
			for _, submitted := range []*api.Submission{nil, &original} {
				want := "unknown"
				if name == "arguments-absent" && submitted == nil {
					want = "accepted"
				}
				got := ReconcileEvidence("caller", "owner", id, submitted, e)
				if got.Outcome.String() != want || freshResolution(got) {
					t.Fatalf("resubmitted=%v: got %+v, want %s", submitted != nil, got, want)
				}
			}
		})
	}
}

func (f *acceptanceFixture) SubmitSet(api.JobSet) (api.SetAcceptance, error) {
	return api.SetAcceptance{}, &api.ServiceError{Code: api.ServiceErrorCodeUnknownMethod}
}

func (f *acceptanceFixture) SubmitWithExtensions(api.SubmissionWithExtensions) (api.AcceptanceResult, error) {
	return api.AcceptanceResult{}, &api.ServiceError{Code: api.ServiceErrorCodeUnknownMethod}
}

// TestNormalizeLabel covers the JOB-A12 limits: trimming, absence, length in
// bytes, and the one-line printable rule.
func TestNormalizeLabel(t *testing.T) {
	long := strings.Repeat("é", MaxLabelBytes/2)
	for _, c := range []struct {
		in, want string
		ok       bool
	}{
		{"", "", true},
		{"   \t ", "", true},
		{"  huggingface.co · model.safetensors \n", "huggingface.co · model.safetensors", true},
		{long, long, true},
		{long + "x", "", false},
		{"a\x00b", "", false},
		{"a\nb", "", false},
		{"a\x7fb", "", false},
		{"a b", "", false},
		{"a b", "", false},
		{"a\xffb", "", false},
	} {
		got, err := NormalizeLabel(c.in)
		if (err == nil) != c.ok || got != c.want {
			t.Errorf("NormalizeLabel(%q) = %q, %v; want %q, ok=%v", c.in, got, err, c.want, c.ok)
		}
	}
	s := api.Submission{Identity: api.RequestIdentity{Key: "k", HistoryEpoch: "e"}, Kind: "download", Label: "a\x01"}
	if ValidateSubmission(s) == nil {
		t.Fatal("a control character in the label validated")
	}
}
