package acceptanceprovider

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
)

// TmpRemoval reports one removed service-owned name, relative to this provider.
// Other hard-link names and caller destinations are never collection targets.
// Bytes is the size the removed file had; a retired journal reports zero.
// Journal marks the retirement of a finished operation's journal and record.
type TmpRemoval struct {
	OperationID string
	Name        string
	Bytes       int64
	Journal     bool
}

type tmpFile struct {
	name   string
	result bool
}

type tmpCollectionCandidate struct {
	journal *journal
	files   []tmpFile
	// unmarked names a visible complete result that carries no ResultLinked
	// mark. A name LinkResult made before the mark existed shows as another
	// link, and the pass records the mark for it.
	unmarked string
	// retire is set for a finished operation whose retention has passed:
	// its journal and record go once none of its files remains.
	retire bool
	// result and partial are the operation's service-allocated names.
	result, partial string
	// needs names the operations this one's journal refers to, its parent
	// and its dependencies, which keep their own journals and records.
	needs []string
}

// tmpCandidate reads retained admission and terminal state, never directory
// entries or lease age. Each call revalidates both owners under the removal lock.
// With partialsOnly, a completed operation's result is never a candidate.
func (p *Provider) tmpCandidate(id string, now time.Time, maxRetention time.Duration, partialsOnly bool) (tmpCollectionCandidate, error) {
	var candidate tmpCollectionCandidate
	p.subjectsMu.RLock()
	association, found := p.subjects[id]
	p.subjectsMu.RUnlock()
	if !found {
		return candidate, errors.New("acceptance: temporary allocation has no journal")
	}
	j, err := p.indexedJournal(id, association)
	if err != nil {
		return candidate, err
	}
	// Every journal names the operations its work needs, in any phase and
	// state: a live dependent or child keeps what it waits on.
	if j.Parent != "" {
		candidate.needs = append(candidate.needs, j.Parent)
	}
	candidate.needs = append(candidate.needs, j.After...)
	if j.Phase != "published" || j.Origin != "" || j.Receipt == nil || j.Receipt.OperationID != id {
		return candidate, nil
	}
	record, err := p.loadOperationRecord(id)
	if err != nil {
		return candidate, err
	}
	if err := validateOperationRecord(j, record); err != nil {
		return candidate, err
	}
	if !record.State.Terminal() {
		return candidate, nil
	}
	if record.UpdatedAt.IsZero() || record.UpdatedAt.After(now) {
		return candidate, errors.New("acceptance: temporary lifetime time is missing or future")
	}
	namer, ok := p.executor.(TmpNamer)
	if !ok {
		return candidate, nil
	}
	result, partial, err := namer.OperationTmpNames(record)
	if errors.Is(err, ErrResultNotNamed) {
		return candidate, nil
	}
	if err != nil {
		return candidate, err
	}
	candidate.journal = j
	candidate.result, candidate.partial = result, partial
	// Only a result LinkResult once gave another name is collected, past
	// its retention and once no other name is left (resultInUse). A result
	// never linked stays: the model catalogue and the download archive
	// queue name it by path, and its caller may read it by identity.
	if record.State == job.StateComplete && !j.ResultLost && !partialsOnly && p.view(record).State == job.StateComplete {
		due, err := p.retentionPassed(record, now, maxRetention)
		if err != nil {
			return candidate, err
		}
		switch {
		case due && j.ResultLinked:
			candidate.files = append(candidate.files, tmpFile{name: result, result: true})
		case !j.ResultLinked:
			candidate.unmarked = result
		}
	}
	keeper, keeps := p.executor.(PartialKeeper)
	keeps = keeps && keeper.KeepsPartial(record)
	if (record.State == job.StateFailed || record.State == job.StateCancelled) && !keeps && !now.Before(record.UpdatedAt.Add(maxRetention)) {
		candidate.files = append(candidate.files, tmpFile{name: partial})
	}
	if !partialsOnly && p.view(record).State.Terminal() && j.Parent == "" && len(j.After) == 0 && j.Group == "" && j.Set == "" && !j.OfferDownload && len(candidate.needs) == 0 {
		due, err := p.retentionPassed(record, now, maxRetention)
		if err != nil {
			return candidate, err
		}
		candidate.retire = due
	}
	return candidate, nil
}

// retentionPassed reports whether a finished operation's result retention
// and the temporary grace have both passed since it ended.
func (p *Provider) retentionPassed(record *job.Record, now time.Time, grace time.Duration) (bool, error) {
	retention := p.resultRetention()
	if retention <= 0 || retention > int64((1<<63-1)/time.Millisecond) {
		return false, errors.New("acceptance: result retention unavailable")
	}
	return !now.Before(record.UpdatedAt.Add(time.Duration(retention) * time.Millisecond).Add(grace)), nil
}

// SetResultHeld gives the provider a function asked, before a linked
// result is collected, whether another owner still holds the file at its
// absolute path. A held result stays, and so do its journal and record.
// It runs under the collection lock and must not call the provider; nil
// holds nothing.
func (p *Provider) SetResultHeld(held func(path string) bool) {
	if held == nil {
		p.held.Store(nil)
		return
	}
	p.held.Store(&held)
}

// resultHeld asks the held function about the result name under the root.
func (p *Provider) resultHeld(name string) bool {
	held := p.held.Load()
	return held != nil && (*held)(filepath.Join(p.root, name))
}

// resultInUse reports whether a linked result still has another name, such
// as a staged model file. It decides only for a result LinkResult gave a
// name; a count that cannot be read never reaches here and keeps the result.
func resultInUse(links int) bool { return links > 1 }

// CollectTmp performs one explicitly requested pass. It schedules no work.
// The host supplies a freshly resolved positive temporary grace on every call.
// Terminal journals stay retained, so interrupted unlink/loss recording repeats.
func (p *Provider) CollectTmp(ctx context.Context, now time.Time, maxRetention time.Duration) ([]TmpRemoval, error) {
	return p.collectTmp(ctx, now, maxRetention, false)
}

// CollectEndedPartials performs one explicitly requested pass over partial
// files only. It removes the service-allocated partial of a failed or
// cancelled operation once minAge has passed since that operation ended. A
// running, pending or transferred operation, a completed result, migrated
// work and caller destinations are never candidates. The host supplies a
// freshly resolved positive age on every call.
func (p *Provider) CollectEndedPartials(ctx context.Context, now time.Time, minAge time.Duration) ([]TmpRemoval, error) {
	return p.collectTmp(ctx, now, minAge, true)
}

// DiscardEndedPartial removes one failed or cancelled operation's partial
// file at once, so the person can get the disk space back without waiting
// for the retention grace. It never removes a result, another operation's
// file, a running operation's partial, or a partial whose bytes have another
// name. An absent partial removes nothing.
func (p *Provider) DiscardEndedPartial(ctx context.Context, operationID string) ([]TmpRemoval, error) {
	if operationID == "" || strings.ContainsAny(operationID, `/\`) {
		return nil, errors.New("acceptance: operation id required")
	}
	if _, ok := p.executor.(TmpNamer); !ok {
		return nil, nil
	}
	p.subjectsMu.RLock()
	association, found := p.subjects[operationID]
	p.subjectsMu.RUnlock()
	if !found {
		return nil, errors.New("acceptance: operation not found")
	}
	p.resultMu.Lock()
	defer p.resultMu.Unlock()
	j, err := p.indexedJournal(operationID, association)
	if err != nil {
		return nil, err
	}
	if j.Phase != "published" || j.Origin != "" || j.Receipt == nil || j.Receipt.OperationID != operationID {
		return nil, errors.New("acceptance: operation has no published record")
	}
	record, err := p.loadOperationRecord(operationID)
	if err != nil {
		return nil, err
	}
	if err := validateOperationRecord(j, record); err != nil {
		return nil, err
	}
	if record.State != job.StateFailed && record.State != job.StateCancelled {
		return nil, errors.New("acceptance: only an ended failed or cancelled download can be discarded")
	}
	namer := p.executor.(TmpNamer)
	_, partial, err := namer.OperationTmpNames(record)
	if err != nil {
		return nil, err
	}
	changed, size, err := p.removeTmp(ctx, partial)
	if errors.Is(err, errTmpAliased) {
		// The bytes have another name, so they are in use; keep them.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !changed {
		return nil, nil
	}
	return []TmpRemoval{{OperationID: operationID, Name: partial, Bytes: size}}, nil
}

func (p *Provider) collectTmp(ctx context.Context, now time.Time, maxRetention time.Duration, partialsOnly bool) ([]TmpRemoval, error) {
	if maxRetention <= 0 || now.IsZero() {
		return nil, errors.New("acceptance: positive temporary retention and clock required")
	}
	if _, ok := p.executor.(TmpNamer); !ok {
		return nil, nil
	}
	p.subjectsMu.RLock()
	ids := make([]string, 0, len(p.subjects))
	for id := range p.subjects {
		ids = append(ids, id)
	}
	p.subjectsMu.RUnlock()
	sort.Strings(ids)
	var removed []TmpRemoval
	var problems []error
	var retiring []string
	needed := map[string]bool{}
	// Work admitted after this reading may name an operation the pass
	// retires; retirement then waits for a later pass.
	relations := p.relations.Load()
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return removed, errors.Join(append(problems, err)...)
		}
		// Candidate admission and effect share the write lock. A completed
		// ReadResult or LinkResult is re-observed before deciding collection.
		p.resultMu.Lock()
		candidate, err := p.tmpCandidate(id, now, maxRetention, partialsOnly)
		if err == nil && candidate.unmarked != "" {
			// Only the mark is written here; a later pass collects the result
			// once its other name is gone and its time has passed. A count
			// that cannot be read, or a mark that cannot be written, leaves
			// the result unmarked and kept, and is no problem of the pass.
			if links, observeErr := p.tmpLinks(ctx, candidate.unmarked); observeErr == nil && resultInUse(links) {
				//unchecked: an unwritten mark keeps the result, which a later pass marks again
				_ = p.recordResultLinked(candidate.journal.Scope, candidate.journal.Identity)
			}
		}
		if err == nil {
			for _, file := range candidate.files {
				// A result another OA owner holds, such as the model
				// catalogue's plain file, stays whatever its link count.
				if file.result && p.resultHeld(file.name) {
					continue
				}
				var changed bool
				var size int64
				changed, size, err = p.removeTmp(ctx, file.name)
				// A delivered result's other name is its ordinary state; a
				// partial with another name stays and is reported.
				if file.result && errors.Is(err, errTmpAliased) {
					err = nil
					if !candidate.journal.ResultLinked {
						//unchecked: an unwritten mark keeps the result, which a later pass marks again
						_ = p.recordResultLinked(candidate.journal.Scope, candidate.journal.Identity)
					}
					continue
				}
				if err != nil {
					break
				}
				if changed {
					removed = append(removed, TmpRemoval{OperationID: id, Name: file.name, Bytes: size})
				}
				if file.result {
					err = p.recordResultLost(candidate.journal.Scope, candidate.journal.Identity)
					if err != nil {
						break
					}
				}
			}
		}
		p.resultMu.Unlock()
		if err != nil {
			// An operation the pass could not read may need any other; none
			// is retired on this pass.
			needed[""] = true
			problems = append(problems, fmt.Errorf("acceptance: collect %s: %w", id, err))
			continue
		}
		for _, need := range candidate.needs {
			needed[need] = true
		}
		if candidate.retire {
			retiring = append(retiring, id)
		}
	}
	if needed[""] || len(retiring) == 0 {
		return removed, errors.Join(problems...)
	}
	if err := p.crashPoint("before-retirement"); err != nil {
		return removed, errors.Join(append(problems, err)...)
	}
	// Admission that names existing work holds relationMu for reading from
	// its check to its index, so no new dependent appears while work is
	// retired.
	p.relationMu.Lock()
	defer p.relationMu.Unlock()
	if p.relations.Load() != relations {
		return removed, errors.Join(problems...)
	}
	for _, id := range retiring {
		if err := ctx.Err(); err != nil {
			return removed, errors.Join(append(problems, err)...)
		}
		if needed[id] {
			continue
		}
		p.resultMu.Lock()
		retired, err := p.retireOperation(ctx, id, now, maxRetention)
		p.resultMu.Unlock()
		if err != nil {
			problems = append(problems, fmt.Errorf("acceptance: retire %s: %w", id, err))
		}
		if retired {
			removed = append(removed, TmpRemoval{OperationID: id, Journal: true})
		}
	}
	return removed, errors.Join(problems...)
}

// retireOperation removes a finished operation's journal and then its
// record, once its retention has passed and none of its files remains, so
// a later start reads only live work. It decides again under the removal
// lock. The journal goes first: a record left by an interrupted retirement
// is finished work no journal names, which a start skips.
func (p *Provider) retireOperation(ctx context.Context, id string, now time.Time, grace time.Duration) (bool, error) {
	candidate, err := p.tmpCandidate(id, now, grace, false)
	if err != nil || !candidate.retire {
		return false, err
	}
	for _, name := range []string{candidate.result, candidate.partial} {
		links, err := p.tmpLinks(ctx, name)
		if err != nil || links != 0 {
			return false, err
		}
	}
	p.subjectsMu.RLock()
	association, found := p.subjects[id]
	p.subjectsMu.RUnlock()
	if !found {
		return false, nil
	}
	path := association.journalPath
	var gone *journal
	err = cas.ChangeLimit(path, maxOperationRecordBytes, func(cur []byte) ([]byte, error) {
		j, err := p.decodeJournal(cur)
		if err != nil {
			return nil, err
		}
		if j.Phase != "published" || j.Receipt == nil || j.Receipt.OperationID != id {
			return nil, errors.New("acceptance: journal changed during retirement")
		}
		gone = j
		return nil, cas.Delete
	})
	if err != nil {
		return false, err
	}
	p.unindexJournal(path, gone)
	record := filepath.Join(p.store.Root(), "jobs", id+".json")
	err = cas.ChangeLimit(record, maxOperationRecordBytes, func(cur []byte) ([]byte, error) {
		if cur == nil {
			return nil, nil
		}
		r, err := job.Decode(cur)
		if err != nil {
			return nil, err
		}
		if !r.State.Terminal() {
			return nil, errors.New("acceptance: record unfinished during retirement")
		}
		return nil, cas.Delete
	})
	return true, err
}

// tmpLinkCount is the native file-identity observation, with an inert seam for
// the unknown-count negative fixture. Unknown and aliased files are kept.
var tmpLinkCount = func(id fileid.FileID) int { return id.Links() }

// errTmpAliased reports a file kept because it has another name. For a
// result the pass keeps it without a problem and records no loss.
var errTmpAliased = errors.New("temporary allocation has another name")

func (p *Provider) removeTmp(ctx context.Context, name string) (bool, int64, error) {
	area, links, err := p.observeTmp(ctx, name)
	if err != nil || area == nil {
		return false, 0, err
	}
	defer area.Close()
	// Another name, such as a staged model file, keeps the file. That is
	// the ordinary state of a delivered result.
	if resultInUse(links) {
		return false, 0, errTmpAliased
	}
	var size int64
	if info, err := area.Lstat(name); err == nil {
		size = info.Size()
	}
	if err := area.Remove(name); err != nil {
		return false, 0, err
	}
	return true, size, nil
}

// tmpLinks reports how many names an owned allocation has, zero when it is
// absent. It changes nothing.
func (p *Provider) tmpLinks(ctx context.Context, name string) (int, error) {
	area, links, err := p.observeTmp(ctx, name)
	if area != nil {
		area.Close()
	}
	return links, err
}

// observeTmp checks that name is an owned allocation reached through no link
// and reads its link count, holding the root it observed through. An absent
// file returns a nil root and no error; an unknown count is an error.
func (p *Provider) observeTmp(ctx context.Context, name string) (*os.Root, int, error) {
	if !filepath.IsLocal(name) || strings.Contains(name, `\`) || strings.HasSuffix(name, ".part") {
		return nil, 0, errors.New("temporary name is not a local allocation")
	}
	parts := strings.Split(name, "/")
	if len(parts) != 2 || (parts[0] != "work" && parts[0] != "results") || parts[1] == "" {
		return nil, 0, errors.New("temporary name is outside the owned allocation")
	}
	area, err := os.OpenRoot(p.root)
	if err != nil {
		return nil, 0, err
	}
	info, err := area.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		area.Close()
		return nil, 0, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		area.Close()
		return nil, 0, errors.New("temporary allocation is not a regular file")
	}
	h, err := fileid.Open(ctx, fileid.Self, filepath.Join(p.root, name), fileid.Options{Links: fileid.RefuseLinks})
	if err != nil {
		area.Close()
		return nil, 0, err
	}
	held, statErr := h.File().Stat()
	links := tmpLinkCount(h.FileID())
	closeErr := h.Close()
	if statErr != nil || closeErr != nil || !os.SameFile(info, held) || links < 1 {
		area.Close()
		return nil, 0, errors.New("temporary allocation is changed or has unknown link count")
	}
	return area, links, nil
}
