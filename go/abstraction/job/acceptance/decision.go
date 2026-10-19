package acceptance

import (
	"fmt"
	"slices"
)

func validIdentity(v RequestIdentity) bool {
	return v.Key != "" && v.HistoryEpoch != "" && v.Attempt >= 0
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

// ValidateResult binds a received receipt to the requested identity and logical
// owner. It does not authenticate the sender or prove its persistence claims.
func ValidateResult(v AcceptanceResult, id RequestIdentity, owner string) error {
	if !validIdentity(id) || owner == "" {
		return fmt.Errorf("identity and owner required")
	}
	if v.Outcome != AcceptanceOutcomeAccepted {
		if v.Receipt != nil {
			return fmt.Errorf("receipt on nonaccepted outcome")
		}
		switch v.Outcome {
		case AcceptanceOutcomeDefinitelyNotAccepted, AcceptanceOutcomeUnknown, AcceptanceOutcomeKeyConflict, AcceptanceOutcomeForbidden, AcceptanceOutcomeInvalid, AcceptanceOutcomeUnavailable:
			return nil
		default:
			return fmt.Errorf("unknown acceptance outcome")
		}
	}
	r := v.Receipt
	if r == nil || r.Identity != id || r.LogicalOwner != owner || r.OperationID == "" || r.HistoryRetentionMs <= 0 {
		return fmt.Errorf("invalid or mismatched acceptance receipt")
	}
	_, err := guaranteeSet(r.AcceptedGuarantees)
	return err
}
