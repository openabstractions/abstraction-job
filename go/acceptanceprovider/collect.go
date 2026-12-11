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

	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
)

// TmpRemoval reports one removed service-owned name, relative to this provider.
// Other hard-link names and caller destinations are never collection targets.
type TmpRemoval struct {
	OperationID string
	Name        string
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
	// Only a result LinkResult once gave another name is collected: its
	// caller received it. A result never linked, such as a finished member of
	// an open group or one a caller has yet to fetch, stays.
	if record.State == job.StateComplete && j.ResultLinked && !j.ResultLost && !partialsOnly {
		retention := p.resultRetention()
		if retention <= 0 || retention > int64((1<<63-1)/time.Millisecond) {
			return candidate, errors.New("acceptance: result retention unavailable")
		}
		if !now.Before(record.UpdatedAt.Add(time.Duration(retention) * time.Millisecond).Add(maxRetention)) {
			candidate.files = append(candidate.files, tmpFile{name: result, result: true})
		}
	}
	// A finished member of an open group reads as running and is never
	// marked here.
	if record.State == job.StateComplete && !j.ResultLinked && !j.ResultLost && !partialsOnly && p.view(record).State == job.StateComplete {
		candidate.unmarked = result
	}
	if (record.State == job.StateFailed || record.State == job.StateCancelled) && !now.Before(record.UpdatedAt.Add(maxRetention)) {
		candidate.files = append(candidate.files, tmpFile{name: partial})
	}
	return candidate, nil
}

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
			if links, observeErr := p.tmpLinks(ctx, candidate.unmarked); observeErr == nil && links > 1 {
				//unchecked: an unwritten mark keeps the result, which a later pass marks again
				_ = p.recordResultLinked(candidate.journal.Scope, candidate.journal.Identity)
			}
		}
		if err == nil {
			for _, file := range candidate.files {
				var changed bool
				changed, err = p.removeTmp(ctx, file.name)
				// A delivered result's other name is its ordinary state; a
				// partial with another name stays and is reported.
				if file.result && errors.Is(err, errTmpAliased) {
					err = nil
					continue
				}
				if err != nil {
					break
				}
				if changed {
					removed = append(removed, TmpRemoval{OperationID: id, Name: file.name})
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
			problems = append(problems, fmt.Errorf("acceptance: collect %s: %w", id, err))
		}
	}
	return removed, errors.Join(problems...)
}

// tmpLinkCount is the native file-identity observation, with an inert seam for
// the unknown-count negative fixture. Unknown and aliased files are kept.
var tmpLinkCount = func(id fileid.FileID) int { return id.Links() }

// errTmpAliased reports a file kept because it has another name. For a
// result the pass keeps it without a problem and records no loss.
var errTmpAliased = errors.New("temporary allocation has another name")

func (p *Provider) removeTmp(ctx context.Context, name string) (bool, error) {
	area, links, err := p.observeTmp(ctx, name)
	if err != nil || area == nil {
		return false, err
	}
	defer area.Close()
	// Another name, such as a staged model file, keeps the file. That is
	// the ordinary state of a delivered result.
	if links > 1 {
		return false, errTmpAliased
	}
	if err := area.Remove(name); err != nil {
		return false, err
	}
	return true, nil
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
