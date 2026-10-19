package acceptanceprovider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
)

// unreadableFolder holds journals the provider could not use at start. It
// sits inside the requests folder and its name has no .json suffix, so the
// start scan never reads it. Nothing in the provider removes what it holds.
const unreadableFolder = "unreadable"

// errJournalProfile marks a journal this provider's execution profile cannot
// recover: a guarantee or execution specification another profile recorded.
// The journal is sound for that profile. The start refuses the store, as it
// did before, and moves nothing. Its text keeps
// the messages these refusals have always carried.
var errJournalProfile = errors.New("acceptance")

// journalUnknownSchema reports a journal a newer provider wrote: its Version
// is above this store's, or it carries a field this provider does not know at
// this store's version. Such a journal is sound and this reader is too old
// (JOB-D7), so the start scan leaves it in place.
func (p *Provider) journalUnknownSchema(b []byte) bool {
	var probe struct{ Version int }
	if json.Unmarshal(b, &probe) != nil {
		return false
	}
	if probe.Version > p.config.Version {
		return true
	}
	if probe.Version != p.config.Version || len(b) > 4*MaxSpecBytes+16384 {
		return false
	}
	// The strict decode refused it. A lenient decode of the on-disk document
	// that succeeds isolates the refusal to an unknown field.
	var doc journalDocument
	return json.Unmarshal(b, &doc) == nil && strict(b, new(journal)) != nil
}

// Options are optional settings for one start of the provider.
type Options struct {
	// SetAside hears each journal the start scan could not use, once per
	// journal per start, before Open returns. path is where the journal is
	// now: in the unreadable folder when it was moved there, or its place in
	// the requests folder when it stayed. reason says why in plain words. nil
	// hears nothing; the log line is written either way.
	SetAside func(path, reason string)
}

// startOptions is the last Options value a start was given.
func startOptions(options []Options) Options {
	if len(options) == 0 {
		return Options{}
	}
	return options[len(options)-1]
}

// startJournal reads, indexes and recovers one journal for the start scan.
// A journal the start cannot use costs only its own operation: it is moved
// into the unreadable folder, or skipped in place when it is not a regular
// file or cannot be read, with one log line, and answers nil. Links are never
// followed and nothing is deleted. Only a journal another execution profile
// recorded answers an error, and the start refuses the store.
func (p *Provider) startJournal(path string) (*journal, error) {
	if err := regularFile(path); err != nil {
		p.setAside(path, "", fmt.Sprintf("is not a regular file or cannot be examined (%v)", err))
		return nil, nil
	}
	b, err := cas.Read(path)
	j, err := p.loadStartJournal(path, b, err)
	if j == nil || err != nil {
		return nil, err
	}
	if err := p.indexJournal(path, j); err != nil {
		// Another journal already holds this operation; the one indexed
		// first keeps it and this one grants nothing.
		p.moveAside(path, err)
		return nil, nil
	}
	if j.Phase != "sealed" {
		if err := p.materialize(path); err != nil {
			p.unindexJournal(path, j)
			p.moveAside(path, err)
			return nil, nil
		}
	}
	return j, nil
}

// moveAside moves a journal that decodes but cannot be used into the
// unreadable folder, or leaves it in place when the move fails.
func (p *Provider) moveAside(path string, cause error) {
	moved, err := p.quarantineJournal(path, true)
	if err != nil {
		p.setAside(path, "", fmt.Sprintf("cannot be used (%v) and could not be moved aside (%v)", cause, err))
		return
	}
	if moved != "" {
		p.setAside(path, moved, fmt.Sprintf("cannot be used (%v)", cause))
	}
}

// setAside writes the start's one log line for a journal it could not use
// and tells the SetAside hook. moved is where the journal went, or "" when
// it stayed in place.
func (p *Provider) setAside(path, moved, reason string) {
	if moved == "" {
		log.Printf("acceptance: journal %s %s; it stays in place and this start skips it", path, reason)
	} else {
		log.Printf("acceptance: journal %s %s; moved it to %s and started without it", path, reason, moved)
	}
	if p.options.SetAside != nil {
		now := moved
		if now == "" {
			now = path
		}
		p.options.SetAside(now, "journal "+reason)
	}
}

// unindexJournal forgets a journal the start indexed and then set aside, so
// it grants nothing.
func (p *Provider) unindexJournal(path string, j *journal) {
	if j.Receipt == nil {
		return
	}
	id := j.Receipt.OperationID
	p.subjectsMu.Lock()
	defer p.subjectsMu.Unlock()
	if record, ok := p.subjects[id]; !ok || record.journalPath != path {
		return
	}
	delete(p.subjects, id)
	drop := func(index map[string][]string, key string) {
		if key == "" {
			return
		}
		index[key] = slices.DeleteFunc(index[key], func(c string) bool { return c == id })
		if len(index[key]) == 0 {
			delete(index, key)
		}
	}
	drop(p.children, j.Parent)
	drop(p.groups, j.Group)
}

// journalHeld reports whether the start held this operation because no
// readable journal names it. Held work is neither offered nor claimed.
func (p *Provider) journalHeld(id string) bool {
	p.subjectsMu.RLock()
	defer p.subjectsMu.RUnlock()
	return p.journalLost[id]
}

// loadStartJournal decodes one journal for the start scan. A journal that
// cannot be decoded, or whose identity does not name its path, is moved into
// the unreadable folder and skipped. A journal that cannot be read, and a
// newer-schema journal, are skipped in place. Each writes one log line and
// answers a nil journal and nil error, so the provider starts with the rest.
// A journal another execution profile recorded answers its error and the
// start refuses the store.
func (p *Provider) loadStartJournal(path string, b []byte, readErr error) (*journal, error) {
	var j *journal
	err := readErr
	if err == nil {
		j, err = p.decodeJournal(b)
	}
	if err == nil && p.requestPath(j.Scope, j.Identity) != path {
		err = errors.New("acceptance: journal identity mismatch")
	}
	if err == nil {
		return j, nil
	}
	if readErr == nil && p.journalUnknownSchema(b) {
		p.setAside(path, "", fmt.Sprintf("has a newer schema (%v) and is kept for a newer provider", err))
		return nil, nil
	}
	if errors.Is(err, errJournalProfile) {
		return nil, err
	}
	// A journal that could not be read is read again under its lock: one that
	// reads now is indexed, one that still cannot be read stays in place.
	moved, moveErr := p.quarantineJournal(path, false)
	if moveErr != nil {
		p.setAside(path, "", fmt.Sprintf("is unreadable (%v) and could not be moved aside (%v)", err, moveErr))
		return nil, nil
	}
	if moved == "" {
		// The journal is gone, or a concurrent writer made it readable. A
		// readable journal is indexed as any other.
		b, readErr := cas.Read(path)
		if readErr != nil || b == nil {
			return nil, nil
		}
		if j, err := p.decodeJournal(b); err == nil && p.requestPath(j.Scope, j.Identity) == path {
			return j, nil
		}
		return nil, nil
	}
	p.setAside(path, moved, fmt.Sprintf("is unreadable (%v)", err))
	return nil, nil
}

// holdUnjournaledWork runs after a start skipped a journal. Every unfinished
// operation with no indexed journal is held: its subject is unknown, so no
// standing decision (JOB-A18) can be made for it, and the executor's store
// neither offers nor claims it. The record itself stays as it is. A store List
// that reads only part of the records holds what it read.
func (p *Provider) holdUnjournaledWork() {
	records, err := p.store.List()
	if err != nil {
		log.Printf("acceptance: listing work after skipping a journal read only part of the store: %v", err)
	}
	p.subjectsMu.Lock()
	defer p.subjectsMu.Unlock()
	for _, r := range records {
		if r == nil || r.State.Terminal() {
			continue
		}
		if _, ok := p.subjects[r.ID]; ok {
			continue
		}
		if p.journalLost == nil {
			p.journalLost = make(map[string]bool)
		}
		p.journalLost[r.ID] = true
		log.Printf("acceptance: operation %s has no readable journal; its subject is unknown and its work is held", r.ID)
	}
}

// quarantinedJournals reports whether the unreadable folder holds any entry.
// A folder that cannot be read for any reason other than its absence counts
// as holding one, so work is never released on an unreadable answer.
func (p *Provider) quarantinedJournals() bool {
	folder := filepath.Join(p.requests(), unreadableFolder)
	if _, err := os.Lstat(folder); errors.Is(err, os.ErrNotExist) {
		return false
	}
	entries, err := os.ReadDir(folder)
	if err != nil {
		log.Printf("acceptance: unreadable journal folder could not be read (%v); unjournaled work stays held", err)
		return true
	}
	return len(entries) > 0
}

// quarantineJournal renames a journal into the unreadable folder under a
// timestamped name that no existing file holds. It holds the journal's CAS
// lock. An unreadable journal is read again first, so one a concurrent writer
// replaced with a readable version stays where it is; a sound journal the
// start cannot use moves as it is. It answers "" when the journal is already
// gone or now reads.
func (p *Provider) quarantineJournal(path string, sound bool) (string, error) {
	unlock, err := cas.LockContext(context.Background(), path, false)
	if err != nil {
		return "", err
	}
	defer unlock()
	if sound {
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
	} else {
		b, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		if j, err := p.decodeJournal(b); err == nil && p.requestPath(j.Scope, j.Identity) == path {
			return "", nil
		}
	}
	folder := filepath.Join(p.requests(), unreadableFolder)
	if err := os.MkdirAll(folder, 0o700); err != nil {
		return "", err
	}
	base := filepath.Base(path)
	stem := base[:len(base)-len(filepath.Ext(base))]
	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	for n := 0; n < 1000; n++ {
		name := fmt.Sprintf("%s-%s.json", stem, stamp)
		if n > 0 {
			name = fmt.Sprintf("%s-%s-%d.json", stem, stamp, n)
		}
		target := filepath.Join(folder, name)
		if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err := os.Rename(path, target); err != nil {
			return "", err
		}
		return target, nil
	}
	return "", errors.New("acceptance: no free name in the unreadable folder")
}
