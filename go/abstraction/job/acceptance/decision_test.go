package acceptance

import "testing"

func TestAcceptanceValidation(t *testing.T) {
	id := RequestIdentity{Key: "key", HistoryEpoch: "epoch"}
	for _, v := range []AcceptanceResult{
		{Outcome: AcceptanceOutcomeAccepted}, {Outcome: AcceptanceOutcome(99)},
		{Outcome: AcceptanceOutcomeUnknown, Receipt: &Receipt{}},
		{Outcome: AcceptanceOutcomeAccepted, Receipt: &Receipt{Identity: id, LogicalOwner: "owner", OperationID: "op", HistoryRetentionMs: 0}},
	} {
		if ValidateResult(v, id, "owner") == nil {
			t.Fatalf("accepted invalid result %+v", v)
		}
	}
	// A retried identity is distinct from its earlier attempt in receipts.
	first := RequestIdentity{Key: "k", HistoryEpoch: "e"}
	retry := RequestIdentity{Key: "k", HistoryEpoch: "e", Attempt: 1}
	receipt := AcceptanceResult{Outcome: AcceptanceOutcomeAccepted, Receipt: &Receipt{Identity: first, LogicalOwner: "o", OperationID: "op", HistoryRetentionMs: 1}}
	if ValidateResult(receipt, retry, "o") == nil {
		t.Fatal("earlier attempt receipt validated for a retry")
	}
}
