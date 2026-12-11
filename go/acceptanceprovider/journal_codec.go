package acceptanceprovider

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Journals keep the private on-disk shape they had before request attempts
// existed. A zero attempt and an unlost result are omitted, so a journal for an
// original request is byte-compatible with providers that decode journals
// strictly and predate attempts. Only a retry attempt, a recorded JOB-A10 loss or
// a stored JOB-A12 label or JOB-A20 extensions write a field such a provider refuses, and it refuses
// that one journal.
type journalIdentity struct {
	Key          string
	HistoryEpoch string
	Attempt      int64 `json:",omitempty"`
}

type journalSubmission struct {
	Identity           journalIdentity
	Kind               string
	Spec               []byte
	RequiredGuarantees []string
}

type journalReceipt struct {
	Identity           journalIdentity
	LogicalOwner       string
	OperationId        string
	AcceptedGuarantees []string
	HistoryRetentionMs int64
}

type journalDocument struct {
	OwnershipProfile string `json:",omitempty"`
	Version          int
	Scope            string
	Subject          *AuthenticatedSubject `json:",omitempty"`
	SubjectOrigin    string                `json:",omitempty"`
	SubjectEvidence  string                `json:",omitempty"`
	Identity         journalIdentity
	Phase            string
	Arguments        *journalSubmission
	Receipt          *journalReceipt
	Reason           string
	WorkSpec         []byte                     `json:",omitempty"`
	WorkRequires     []string                   `json:",omitempty"`
	OfferDownload    bool                       `json:",omitempty"`
	Origin           string                     `json:",omitempty"`
	ResultLost       bool                       `json:",omitempty"`
	ResultLinked     bool                       `json:",omitempty"`
	Label            string                     `json:",omitempty"`
	LabelDerived     bool                       `json:",omitempty"`
	Extensions       map[string]json.RawMessage `json:",omitempty"`
	Parent           string                     `json:",omitempty"`
	After            []string                   `json:",omitempty"`
	AfterOn          string                     `json:",omitempty"`
	Group            string                     `json:",omitempty"`
	Set              string                     `json:",omitempty"`
}

func toJournalIdentity(id api.RequestIdentity) journalIdentity {
	return journalIdentity{Key: id.Key, HistoryEpoch: id.HistoryEpoch, Attempt: id.Attempt}
}

func (id journalIdentity) api() api.RequestIdentity {
	return api.RequestIdentity{Key: id.Key, HistoryEpoch: id.HistoryEpoch, Attempt: id.Attempt}
}

func (j journal) MarshalJSON() ([]byte, error) {
	doc := journalDocument{OwnershipProfile: j.OwnershipProfile, Version: j.Version, Scope: j.Scope, Subject: j.Subject, SubjectOrigin: j.SubjectOrigin, SubjectEvidence: j.SubjectEvidence, Identity: toJournalIdentity(j.Identity), Phase: j.Phase, Reason: j.Reason,
		WorkSpec: j.WorkSpec, WorkRequires: j.WorkRequires, OfferDownload: j.OfferDownload, Origin: j.Origin, ResultLost: j.ResultLost, ResultLinked: j.ResultLinked, Label: j.Label, LabelDerived: j.LabelDerived, Extensions: j.Extensions,
		Parent: j.Parent, After: j.After, AfterOn: j.AfterOn, Group: j.Group, Set: j.Set}
	if s := j.Arguments; s != nil {
		doc.Arguments = &journalSubmission{Identity: toJournalIdentity(s.Identity), Kind: s.Kind, Spec: s.Spec, RequiredGuarantees: s.RequiredGuarantees}
	}
	if r := j.Receipt; r != nil {
		doc.Receipt = &journalReceipt{Identity: toJournalIdentity(r.Identity), LogicalOwner: r.LogicalOwner, OperationId: r.OperationID,
			AcceptedGuarantees: r.AcceptedGuarantees, HistoryRetentionMs: r.HistoryRetentionMs}
	}
	return json.Marshal(doc)
}

// UnmarshalJSON refuses unknown fields itself: a custom decoder does not inherit
// the caller's DisallowUnknownFields setting.
func (j *journal) UnmarshalJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	var doc journalDocument
	if err := d.Decode(&doc); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return fmt.Errorf("acceptance: trailing journal data")
	}
	*j = journal{OwnershipProfile: doc.OwnershipProfile, Version: doc.Version, Scope: doc.Scope, Subject: doc.Subject, SubjectOrigin: doc.SubjectOrigin, SubjectEvidence: doc.SubjectEvidence, Identity: doc.Identity.api(), Phase: doc.Phase, Reason: doc.Reason,
		WorkSpec: doc.WorkSpec, WorkRequires: doc.WorkRequires, OfferDownload: doc.OfferDownload, Origin: doc.Origin, ResultLost: doc.ResultLost, ResultLinked: doc.ResultLinked, Label: doc.Label, LabelDerived: doc.LabelDerived, Extensions: doc.Extensions,
		Parent: doc.Parent, After: doc.After, AfterOn: doc.AfterOn, Group: doc.Group, Set: doc.Set}
	if s := doc.Arguments; s != nil {
		j.Arguments = &api.Submission{Identity: s.Identity.api(), Kind: s.Kind, Spec: s.Spec, RequiredGuarantees: s.RequiredGuarantees}
	}
	if r := doc.Receipt; r != nil {
		j.Receipt = &api.Receipt{Identity: r.Identity.api(), LogicalOwner: r.LogicalOwner, OperationID: r.OperationId,
			AcceptedGuarantees: r.AcceptedGuarantees, HistoryRetentionMs: r.HistoryRetentionMs}
	}
	return nil
}
