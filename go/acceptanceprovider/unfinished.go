package acceptanceprovider

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	cas "github.com/openabstractions/abstraction-cas/go"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// UnfinishedWork is one accepted operation of an owned root whose operation
// record has not ended: the receiving boundary's binding it was accepted
// under and the caller's original submission, with its request key.
type UnfinishedWork struct {
	OperationID string
	Binding     Binding
	Submission  api.Submission
}

// maxUnfinishedJournals bounds the journals ListUnfinished reads, and
// maxUnfinishedSpecBytes the submission bytes it holds; work past either is
// skipped and counted.
const maxUnfinishedJournals = 65536

var maxUnfinishedSpecBytes = 64 << 20

// ListUnfinished reads an owned root's journals and operation records and
// writes nothing. Each journal and record is decoded strictly, by the
// provider's journal decoder and the generated job codec; one that does not
// decode, names another identity or points at a missing record is skipped and
// counted. executor is the execution the root's recorded profile names; its
// preparation checks each journal's execution specification as a start
// would. The answer is in operation-id order. A host that takes the root over
// must hold AcquireHost across the read for an authoritative answer.
func ListUnfinished(root string, executor Executor) ([]UnfinishedWork, int, error) {
	if root == "" {
		return nil, 0, errors.New("acceptance: private root required")
	}
	data, err := readPrivate(filepath.Join(root, "acceptance", "owner.json"))
	if err != nil {
		return nil, 0, err
	}
	if data == nil {
		return nil, 0, nil
	}
	var c configuration
	if err := strict(data, &c); err != nil {
		return nil, 0, fmt.Errorf("%w: unreadable owner configuration", ErrIncompatibleStorage)
	}
	if executor == nil || c.Execution != executor.Profile() {
		return nil, 0, fmt.Errorf("%w: the root records execution profile %q", ErrIncompatibleStorage, c.Execution)
	}
	p := &Provider{root: root, config: c, executor: executor}
	dir, err := os.Open(p.requests())
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	entries, err := dir.ReadDir(maxUnfinishedJournals + 1)
	//unchecked: a read-only directory handle has nothing to flush
	dir.Close()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, 0, err
	}
	if len(entries) > maxUnfinishedJournals {
		return nil, 0, fmt.Errorf("acceptance: more than %d journals exceed what this reader takes", maxUnfinishedJournals)
	}
	var out []UnfinishedWork
	skipped, held := 0, 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(p.requests(), entry.Name())
		work, ok := p.unfinishedAt(path)
		switch {
		case ok && work != nil:
			if held += len(work.Submission.Spec); held > maxUnfinishedSpecBytes {
				skipped++
				continue
			}
			out = append(out, *work)
		case !ok:
			skipped++
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].OperationID < out[b].OperationID })
	return out, skipped, nil
}

// unfinishedAt reads one journal: the work when its record is unfinished, nil
// and true when it ended or was never published, false when it is unreadable.
func (p *Provider) unfinishedAt(path string) (*UnfinishedWork, bool) {
	if regularFile(path) != nil {
		return nil, false
	}
	b, err := cas.ReadLimit(path, 4*MaxSpecBytes+16384)
	if err != nil || b == nil {
		return nil, false
	}
	j, err := p.decodeJournal(b)
	if err != nil || p.requestPath(j.Scope, j.Identity) != path {
		return nil, false
	}
	if j.Phase == "sealed" {
		return nil, true
	}
	if j.Arguments == nil || j.Receipt == nil || !validOperationID(j.Receipt.OperationID) {
		return nil, false
	}
	// A set member's relations belong to its set; it stands alone nowhere.
	if j.Parent != "" || len(j.After) != 0 || j.AfterOn != "" || j.Group != "" || j.Set != "" {
		return nil, false
	}
	id := j.Receipt.OperationID
	recordPath := filepath.Join(p.root, "jobs", id+".json")
	_, err = os.Lstat(recordPath)
	switch {
	case errors.Is(err, os.ErrNotExist) && j.Phase == "prepared":
		// Accepted and not yet inserted: the work is unfinished.
	case err != nil || regularFile(recordPath) != nil:
		return nil, false
	default:
		raw, err := cas.ReadLimit(recordPath, maxOperationRecordBytes)
		if err != nil || raw == nil {
			return nil, false
		}
		record, err := job.Decode(raw)
		if err != nil || record.ID != id {
			return nil, false
		}
		if record.State.Terminal() {
			return nil, true
		}
	}
	submission := *j.Arguments
	submission.Spec = slices.Clone(submission.Spec)
	submission.RequiredGuarantees = slices.Clone(submission.RequiredGuarantees)
	return &UnfinishedWork{OperationID: id, Binding: journalBinding(j), Submission: submission}, true
}
