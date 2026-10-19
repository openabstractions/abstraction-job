package job

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"sync"
	"time"

	watch "github.com/openabstractions/abstraction-watch/go"
)

// A FileStore's records change through two paths, and its change events cover
// both (IDLE-WAKE-ON-WRITE). A write this process makes through any FileStore
// on the same root is announced to this process's subscribers by the write
// itself. A write by another process is seen by the DirSource on the
// record folder. A filesystem read or write can recover a lost watch.

// changeSettle collapses one write's folder events, a temporary file and its
// rename, into one signal.
const changeSettle = 50 * time.Millisecond

// StoreChanges says that a store's records may have changed, without reading
// them. Signals coalesce: a subscriber that was busy reads the store once for
// every write it missed. Changes closes when Close is called.
type StoreChanges struct {
	changes chan struct{}
	hub     *changeHub
	store   Store
	detach  func()
	once    sync.Once
	mu         sync.Mutex
	closed     bool
	generation uint64
}

// Changes carries one signal per change, coalesced.
func (c *StoreChanges) Changes() <-chan struct{} { return c.changes }

// Mechanism is how these events learn of another process's write: native
// or the fallback declared by the actual folder source (WATCH-S1).
func (c *StoreChanges) Mechanism() watch.Mechanism {
	if c.hub == nil {
		return watch.None
	}
	return c.hub.mechanismNow()
}

// Close stops the events and closes Changes. It is safe to call more than once.
func (c *StoreChanges) Close() error {
	c.once.Do(func() {
		if c.hub != nil {
			c.hub.leave(c)
			return
		}
		if c.detach != nil {
			c.detach()
		}
		c.finish()
	})
	return nil
}

func (c *StoreChanges) signal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.generation++
	select {
	case c.changes <- struct{}{}:
	default:
	}
}

func (c *StoreChanges) currentGeneration() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

func (c *StoreChanges) finish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	close(c.changes)
}

// changing is a store that announces its writes.
type changing interface {
	WatchChanges() *StoreChanges
}

// WatchChanges returns s's change events. For an unannounced store, reads
// made through the returned handle supply its invalidations.
func WatchChanges(s Store) *StoreChanges {
	if c, ok := s.(changing); ok {
		return c.WatchChanges()
	}
	return &StoreChanges{changes: make(chan struct{}, 1), store: s}
}

// Load reads through this handle. A store with no announcement capability
// produces one invalidation for each caller read through it. Event consumers
// can read the original store to avoid invalidating the event they just used.
func (c *StoreChanges) Load(id string) (*Record, error) {
	record, err := c.store.Load(id)
	if c.hub == nil && c.detach == nil {
		c.signal()
	}
	return record, err
}

// List is the equivalent caller read for the whole store.
func (c *StoreChanges) List() ([]*Record, error) {
	records, err := c.store.List()
	if c.hub == nil && c.detach == nil {
		c.signal()
	}
	return records, err
}

// WatchChanges returns this store's change events: its own writes at once,
// another process's through the folder notification.
func (s *FileStore) WatchChanges() *StoreChanges {
	return listenChanges(s)
}

// Subscribe makes FileStore Watchable: Watch reads the store when its change
// events say so.
func (s *FileStore) Subscribe(kind string) (Subscription, error) {
	return watchChanges(s, kind, 0, s.WatchChanges()), nil
}

// Mechanism is how this store's change events learn of another process's
// write: the running events' mechanism, or before any, the platform's.
func (s *FileStore) Mechanism() watch.Mechanism {
	h := s.changeHub()
	if h != nil {
		return h.mechanismNow()
	}
	if m := watch.DirsDeclared(); m != watch.None {
		return m
	}
	return watch.None
}

// changesKey names the store's root for this process's announcements. Every
// FileStore on one root shares it.
func (s *FileStore) changesKey() string {
	if s.key != "" {
		return s.key
	}
	return rootKey(s.root)
}

func rootKey(root string) string {
	if abs, err := filepath.Abs(root); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(root)
}

func (s *FileStore) changeHub() *changeHub {
	hubs.mu.Lock()
	defer hubs.mu.Unlock()
	h := hubs.byRoot[s.changesKey()]
	return h
}

// hubs holds one changeHub per watched root in this process.
var hubs struct {
	mu     sync.Mutex
	byRoot map[string]*changeHub
}

// changeHub joins one root's announcements and folder notification. Its
// goroutine owns the source from arming through close.
type changeHub struct {
	key string
	dir string

	mu        sync.Mutex
	listeners map[*StoreChanges]struct{}
	mechanism watch.Mechanism

	armed            chan struct{}
	quit             chan struct{}
	done             chan struct{}
	rearm            chan struct{}
	arming           chan struct{} // shared by callers of an unarmed hub, under mu
	generation       uint64
	cacheGeneration  uint64
	readOrder        uint64
	listOrder        uint64
	observed         map[string]observedRecord
}

func listenChanges(store *FileStore) *StoreChanges {
	key := store.changesKey()
	dir := filepath.Join(key, "jobs")
	hubs.mu.Lock()
	h := hubs.byRoot[key]
	start := h == nil
	if h == nil {
		h = &changeHub{key: key, dir: dir, listeners: map[*StoreChanges]struct{}{},
			armed: make(chan struct{}), quit: make(chan struct{}), done: make(chan struct{}),
			rearm: make(chan struct{}, 1), observed: map[string]observedRecord{}}
		if hubs.byRoot == nil {
			hubs.byRoot = map[string]*changeHub{}
		}
		hubs.byRoot[key] = h
	}
	c := &StoreChanges{changes: make(chan struct{}, 1), hub: h, store: store}
	h.mu.Lock()
	h.listeners[c] = struct{}{}
	h.mu.Unlock()
	hubs.mu.Unlock()
	if start {
		go h.run()
	}
	// A write after this returns is seen: the folder notification is armed.
	<-h.armed
	return c
}

// leave removes c and closes its Changes. The last subscriber stops the hub.
func (h *changeHub) leave(c *StoreChanges) {
	hubs.mu.Lock()
	h.mu.Lock()
	delete(h.listeners, c)
	c.finish()
	last := len(h.listeners) == 0
	h.mu.Unlock()
	if last && hubs.byRoot[h.key] == h {
		delete(hubs.byRoot, h.key)
	}
	hubs.mu.Unlock()
	if last {
		close(h.quit)
		<-h.done
	}
}

func (h *changeHub) broadcastLocked(except *StoreChanges) {
	h.generation++
	for c := range h.listeners {
		if c != except {
			c.signal()
		}
	}
}

func (h *changeHub) mechanismNow() watch.Mechanism {
	<-h.armed
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.mechanism
}

// tryRearm shares the one attempt already in flight after a known failure.
// Only an actual caller's FileStore operation requests another attempt.
func (h *changeHub) tryRearm() {
	if h == nil {
		return
	}
	<-h.armed
	h.mu.Lock()
	if h.mechanism != watch.None {
		h.mu.Unlock()
		return
	}
	if h.arming == nil {
		h.arming = make(chan struct{})
		h.rearm <- struct{}{}
	}
	armed := h.arming
	h.mu.Unlock()
	select {
	case <-armed:
	case <-h.done:
	}
}

func (h *changeHub) arm() *watch.DirSource {
	source, err := watch.NewDirSource([]string{h.dir}, nil, changeSettle)
	if err != nil {
		return nil
	}
	return source
}

func (h *changeHub) armedSource(source *watch.DirSource, invalidated bool) <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	var events <-chan struct{}
	h.mechanism = watch.None
	if source != nil {
		h.mechanism = source.Mechanism()
		events = source.Changes()
	}
	// Each source lifetime has its own cache boundary. Ordinary job updates
	// advance read ordering without clearing every settled record.
	h.cacheGeneration++
	if invalidated {
		h.broadcastLocked(nil)
	} else {
		// A newly armed watch fences each FileStore's directory-entry cache.
		h.generation++
	}
	if h.arming != nil {
		close(h.arming)
		h.arming = nil
	}
	return events
}

func (h *changeHub) run() {
	defer close(h.done)
	source := h.arm()
	initialLoss := source == nil
	if initialLoss {
		source = h.arm()
	}
	events := h.armedSource(source, initialLoss)
	close(h.armed)
	defer func() {
		if source != nil {
			_ = source.Close()
		}
	}()
	for {
		select {
		case <-h.quit:
			return
		case <-h.rearm:
			if source == nil {
				source = h.arm()
				events = h.armedSource(source, false)
			}
		case _, open := <-events:
			if open {
				h.announce()
				continue
			}
			h.mu.Lock()
			h.mechanism, h.arming = watch.None, make(chan struct{})
			h.mu.Unlock()
			_ = source.Close()
			source = h.arm()
			events = h.armedSource(source, true)
		}
	}
}

// Record observations include all persisted bytes, including cancellation
// intent. A watch's human-facing JOB-N1 fingerprint remains independent.
type recordStamp [sha256.Size]byte

type observedRecord struct {
	stamp    recordStamp
	order    uint64
	hasStamp bool
	missing  bool
}

type changeRead struct {
	hub             *changeHub
	generation      uint64
	cacheGeneration uint64
	order           uint64
	unarmed         bool
}

func (h *changeHub) reading() changeRead {
	if h == nil {
		return changeRead{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.readOrder++
	return changeRead{hub: h, generation: h.generation, cacheGeneration: h.cacheGeneration,
		order: h.readOrder, unarmed: h.mechanism == watch.None}
}

func (h *changeHub) announce() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.broadcastLocked(nil)
}

func (r changeRead) cacheMatches(id string, stamp recordStamp) bool {
	h := r.hub
	if h == nil {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	old, seen := h.observed[id]
	return !seen || old.hasStamp && !old.missing && old.stamp == stamp
}

func (r changeRead) record(id string, stamp recordStamp, missing bool) {
	h := r.hub
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	old, seen := h.observed[id]
	if r.generation != h.generation || r.order <= h.listOrder || r.order <= old.order {
		return
	}
	known := seen || h.listOrder != 0
	if seen || !missing {
		h.observed[id] = observedRecord{stamp: stamp, order: r.order, hasStamp: !missing, missing: missing}
	}
	if known && (missing != (!seen || old.missing) || !missing && seen && (!old.hasStamp || stamp != old.stamp)) {
		h.broadcastLocked(nil)
	}
}

// list adopts directory membership even if one of its members did not
// decode. An unreadable member keeps its last confirmed body, if any.
// The adopter publishes newly confirmed changes to its peers exactly once.
func (r changeRead) list(names []string, stamps map[string]recordStamp, except *StoreChanges) {
	h := r.hub
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if r.generation != h.generation || r.order <= h.listOrder {
		return
	}
	changed := false
	for _, id := range names {
		old, seen := h.observed[id]
		if old.order > r.order {
			continue
		}
		stamp, decoded := stamps[id]
		if old.missing || !seen && h.listOrder != 0 || decoded && seen && (!old.hasStamp || stamp != old.stamp) {
			changed = true
		}
		old.order, old.missing = r.order, false
		if decoded {
			old.stamp, old.hasStamp = stamp, true
		}
		h.observed[id] = old
	}
	for id, old := range h.observed {
		if old.order < r.order {
			changed = changed || !old.missing
			delete(h.observed, id)
		}
	}
	h.listOrder = r.order
	if changed {
		h.broadcastLocked(except)
	}
}

// readout is one read of a kind's records, or why it failed.
type readout struct {
	records []*Record
	err     error
}

// unreadStamp is the stamp of a failed read: an outage is said once, and the
// first good read after it is said even when nothing moved (WATCH-U1).
const unreadStamp = "\x00unread"

// changeWatch is Watch over a store's change events: the store is read once
// per signal and on entry to Next, and a read that shows no JOB-N1 change
// says nothing.
type changeWatch struct {
	store   Store
	kind    string
	changes *StoreChanges
	sub     *watch.Subscription[readout]
	ch      chan []*Record
	forward sync.Once
	joined  chan struct{}

	// posting orders reads with their posts: a read that started later is
	// never overtaken by an earlier one.
	posting        sync.Mutex
	readGeneration uint64

	mu       sync.Mutex
	good     []*Record
	lastRead time.Time
	failing  bool
	started  time.Time
}

func watchChanges(s Store, kind string, budget time.Duration, changes *StoreChanges) *changeWatch {
	w := &changeWatch{store: s, kind: kind, changes: changes, ch: make(chan []*Record, 1), joined: make(chan struct{}), started: time.Now()}
	// Subscribed before the first read. New evidence from this read also
	// reaches existing subscribers, independently of this watch's snapshot.
	first, stamp := w.read(false)
	w.sub = watch.Push(first, stamp, budget)
	go func() {
		defer close(w.joined)
		for range changes.Changes() {
			w.refresh(false)
		}
	}()
	return w
}

func (w *changeWatch) refresh(caller bool) {
	w.posting.Lock()
	defer w.posting.Unlock()
	if caller || w.readGeneration != w.changes.currentGeneration() {
		w.sub.Post(w.read(caller))
	}
}

func (w *changeWatch) read(caller bool) (readout, string) {
	w.readGeneration = w.changes.currentGeneration()
	var all []*Record
	var err error
	if file, ok := w.store.(*FileStore); ok {
		if caller {
			w.changes.hub.tryRearm()
		}
		all, err = file.listRecords(w.changes.hub, w.changes)
	} else {
		all, err = w.store.List()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		w.failing = true
		return readout{err: err}, unreadStamp
	}
	mine := make([]*Record, 0, len(all))
	for _, r := range all {
		if r.Kind == w.kind {
			mine = append(mine, r)
		}
	}
	w.good, w.lastRead, w.failing = mine, time.Now(), false
	return readout{records: mine}, fingerprint(mine)
}

// Mechanism is how this watch learns of another process's write.
func (w *changeWatch) Mechanism() watch.Mechanism { return w.changes.Mechanism() }

func (w *changeWatch) Records() []*Record {
	w.mu.Lock()
	defer w.mu.Unlock()
	return snapshotOf(w.good)
}

// Next reads on entry, as a polled watch does: a write that returned before
// Next was called is in its answer.
func (w *changeWatch) Next(ctx context.Context) (Notice, error) {
	w.refresh(true)
	return w.next(ctx)
}

func (w *changeWatch) next(ctx context.Context) (Notice, error) {
	for {
		n, err := w.sub.Next(ctx)
		if err != nil {
			return Notice{}, err
		}
		w.mu.Lock()
		good, failing, unread := snapshotOf(w.good), w.failing, w.unread()
		w.mu.Unlock()
		switch {
		case n.Quiet && failing:
			// Quiet is never said while reads fail.
			continue
		case n.Quiet:
			return Notice{Records: good, Quiet: true, Silence: n.Silence}, nil
		case n.Now.err != nil:
			return Notice{Records: good, Unavailable: true, Unread: unread}, nil
		}
		return Notice{Records: snapshotOf(n.Now.records)}, nil
	}
}

// unread is the time since the last good read; with none yet, the watch's age.
func (w *changeWatch) unread() time.Duration {
	if w.lastRead.IsZero() {
		return time.Since(w.started)
	}
	return time.Since(w.lastRead)
}

func (w *changeWatch) Changes() <-chan []*Record {
	w.forward.Do(func() { go w.forwardChanges() })
	return w.ch
}

// forwardChanges reports nothing during an outage (WATCH-U1).
func (w *changeWatch) forwardChanges() {
	// The first receiver asks for a current snapshot, including writes
	// whose native notice is still pending. Later reads are event-owned.
	w.refresh(true)
	for {
		n, err := w.next(context.Background())
		if err != nil {
			return
		}
		if n.Quiet || n.Unavailable {
			continue
		}
		select {
		case <-w.ch:
		default:
		}
		w.ch <- n.Records
	}
}

func (w *changeWatch) Close() error {
	w.changes.Close()
	<-w.joined
	return w.sub.Close()
}
