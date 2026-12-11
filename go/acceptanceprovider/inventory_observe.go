package acceptanceprovider

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	watch "github.com/openabstractions/abstraction-watch/go"
	cursorcodec "github.com/openabstractions/abstraction-watch/go/cursor"
)

// LongPollMethod names the job methods that wait up to 30 s past the
// ordinary call budget: FollowWork and FollowJob (JOB-N2, JOB-N3), and the
// inventory observes (JOB-N4).
func LongPollMethod(service, method string) bool {
	switch service {
	case "abstraction.job/operations@1":
		return method == "FollowWork" || method == "FollowJob"
	case "abstraction.job/inventory@1":
		return method == "ObserveInventory"
	case OperatorService:
		return method == "ObserveAccountInventory"
	}
	return false
}

// advanceInventory wakes the inventory observes after a journal write the
// job store's change events do not carry.
func (p *Provider) advanceInventory() {
	_, gate := p.workObservationSource()
	gate.Advance()
}

// ObserveInventory waits for a change ListWork would answer differently for
// this scope (JOB-N4).
func (b *bound) ObserveInventory(after string, waitMS int64) (api.InventoryObservation, error) {
	return b.observeInventory(b.callContext(), after, waitMS, false, func() access { return accessAllowed })
}

func (h methodInventory) ObserveInventory(after string, waitMS int64) (api.InventoryObservation, error) {
	permit := func() access { return h.permit("abstraction.job/inventory@1", "ObserveInventory", "") }
	switch permit() {
	case accessUnavailable:
		return api.InventoryObservation{Outcome: api.InventoryObservationOutcomeUnavailable}, nil
	case accessDenied:
		return api.InventoryObservation{Outcome: api.InventoryObservationOutcomeForbidden}, nil
	}
	b, ok := h.allowed.(*bound)
	if !ok {
		return h.allowed.ObserveInventory(after, waitMS)
	}
	return b.observeInventory(b.callContext(), after, waitMS, false, permit)
}

// ObserveAccountInventory is decided by abstraction.job/inventory.read before
// any record is read, and again after every read and wake (JOB-N4).
func (h methodOperator) ObserveAccountInventory(after string, waitMS int64) (api.InventoryObservation, error) {
	permit := func() access { return h.grant("ObserveAccountInventory") }
	switch permit() {
	case accessUnavailable:
		return api.InventoryObservation{Outcome: api.InventoryObservationOutcomeUnavailable}, nil
	case accessDenied:
		return api.InventoryObservation{Outcome: api.InventoryObservationOutcomeForbidden}, nil
	}
	return h.bound.observeInventory(h.bound.callContext(), after, waitMS, true, permit)
}

// observeInventory is the one invalidation observe of both inventories. Its
// cursor binds the provider instance, the listing and its caller, and a
// digest of the snapshots the listing would return now.
func (b *bound) observeInventory(ctx context.Context, after string, waitMS int64, account bool, permit func() access) (api.InventoryObservation, error) {
	refusal := func(outcome api.InventoryObservationOutcome) (api.InventoryObservation, error) {
		next := ""
		if outcome == api.InventoryObservationOutcomeGap {
			next = after
		}
		return api.InventoryObservation{Outcome: outcome, Next: next}, nil
	}
	if waitMS < 0 || waitMS > 30000 || len(after) > 256 || !utf8.ValidString(after) {
		return refusal(api.InventoryObservationOutcomeInvalid)
	}
	if b.scope == "" {
		return refusal(api.InventoryObservationOutcomeForbidden)
	}
	caller, ok := b.inventorySessionScope()
	if !ok {
		return refusal(api.InventoryObservationOutcomeUnavailable)
	}
	listing := "abstraction.job/inventory@1#ListWork"
	if account {
		listing = OperatorService + "#ListAccountWork"
	}
	boundData, _ := json.Marshal([]string{listing, caller})
	boundStamp := sha256.Sum256(boundData)
	boundWord := hex.EncodeToString(boundStamp[:])
	epoch, gate := b.provider.workObservationSource()
	codec := cursorcodec.Codec{Separator: ":", Scoped: true}
	if after != "" {
		envelope, ok := codec.Parse(after)
		if !ok || !envelope.Hex(16, 32, 32) {
			return refusal(api.InventoryObservationOutcomeInvalid)
		}
		if !envelope.Bound(epoch, boundWord) {
			return refusal(api.InventoryObservationOutcomeGap)
		}
	}
	owns := b.ownsJournal
	if account {
		owns = func(*journal) bool { return true }
	}
	var answer api.InventoryObservation
	var changes *job.StoreChanges
	var joined chan struct{}
	defer func() {
		if changes != nil {
			//unchecked: Close on store change events is idempotent and returns nil.
			_ = changes.Close()
			<-joined
		}
	}()
	denied := api.InventoryObservationOutcomeForbidden
	outcome, err := gate.Wait(ctx, time.Duration(waitMS)*time.Millisecond, watch.Probe{
		Read: func() (bool, error) {
			if waitMS > 0 && changes == nil {
				// Armed before the read, inside the gate's armed pass: a
				// write during the read signals again.
				changes = job.WatchChanges(b.provider.store)
				joined = make(chan struct{})
				go func() {
					defer close(joined)
					for range changes.Changes() {
						gate.Advance()
					}
				}()
			}
			stamp, err := b.provider.inventoryStamp(owns)
			if err != nil {
				answer = api.InventoryObservation{Outcome: api.InventoryObservationOutcomeUnavailable}
				return true, nil
			}
			next := codec.Encode(cursorcodec.Envelope{Epoch: epoch, Scope: boundWord, Payload: stamp})
			answer = api.InventoryObservation{Outcome: api.InventoryObservationOutcomeChanged, Next: next}
			return next != after, nil
		},
		Recheck: func() error {
			switch permit() {
			case accessAllowed:
				return nil
			case accessUnavailable:
				denied = api.InventoryObservationOutcomeUnavailable
			}
			return errors.New("acceptance: inventory observation authority refused")
		},
	})
	if err != nil {
		if ctx.Err() != nil {
			return api.InventoryObservation{}, ctx.Err()
		}
		return refusal(denied)
	}
	switch outcome {
	case watch.Answered:
		return answer, nil
	case watch.Unchanged:
		answer.Outcome = api.InventoryObservationOutcomeUnchanged
		return answer, nil
	default:
		return refusal(api.InventoryObservationOutcomeUnavailable)
	}
}

// inventoryStamp digests, in journal name order, the snapshot the inventory
// lists would return for every published operation owns accepts. Records
// come from the store's cached List; journals from a cache keyed by each
// file's size and settled write time.
func (p *Provider) inventoryStamp(owns func(*journal) bool) (string, error) {
	entries, err := os.ReadDir(p.requests())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	records, err := p.store.List()
	if err != nil {
		return "", err
	}
	byID := make(map[string]*job.Record, len(records))
	for _, r := range records {
		byID[r.ID] = r
	}
	digest := sha256.New()
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		seen[entry.Name()] = true
		j, err := p.inventoryJournals.read(p, entry)
		if err != nil {
			// A journal mid-replacement reads again on the next change; a
			// broken one is ListWork's to report.
			continue
		}
		if j.Phase != "published" || j.Receipt == nil || !owns(j) {
			// A journal counts once published: the account units list only
			// those, and publication follows the record within one
			// admission, which then answers one change.
			continue
		}
		record := byID[j.Receipt.OperationID]
		if record == nil {
			// Admission publishes the record before the inventory lists it.
			continue
		}
		snapshot := operationSnapshot(j, p.view(record), p.executor, j.ResultLost)
		data, err := json.Marshal(snapshot)
		if err != nil {
			return "", err
		}
		digest.Write(data)
		digest.Write([]byte{0})
	}
	p.inventoryJournals.keep(seen)
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// journalCache keeps decoded journals for inventoryStamp. A row answers only
// while its file shows the same size and a write time that settled before
// it was read, as the job store's list cache does.
type journalCache struct {
	mu   sync.Mutex
	rows map[string]journalRow
}

type journalRow struct {
	size    int64
	modTime time.Time
	journal *journal
}

// journalSettle matches the job store's list settle window.
const journalSettle = 5 * time.Second

func (c *journalCache) read(p *Provider, entry os.DirEntry) (*journal, error) {
	now := time.Now()
	info, err := entry.Info()
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	row, ok := c.rows[entry.Name()]
	c.mu.Unlock()
	if ok && row.size == info.Size() && row.modTime.Equal(info.ModTime()) {
		return row.journal, nil
	}
	remaining := int64(4*MaxSpecBytes + 16384)
	data, err := inventoryRead(filepath.Join(p.requests(), entry.Name()), &remaining)
	if err != nil {
		return nil, err
	}
	j, err := p.decodeJournal(data)
	if err != nil {
		return nil, err
	}
	if now.Sub(info.ModTime()) >= journalSettle {
		c.mu.Lock()
		if c.rows == nil {
			c.rows = map[string]journalRow{}
		}
		c.rows[entry.Name()] = journalRow{size: info.Size(), modTime: info.ModTime(), journal: j}
		c.mu.Unlock()
	}
	return j, nil
}

// keep drops the rows of journals no longer listed.
func (c *journalCache) keep(seen map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name := range c.rows {
		if !seen[name] {
			delete(c.rows, name)
		}
	}
}
