package job

import (
	"encoding/json"
	"maps"
	"os"
	"slices"
	"sync"
	"time"
)

// listSettle is how long a record file must have kept its write time before
// List answers it from memory. A write inside the window can leave size and
// write time unchanged on a file system with coarse timestamps (FAT keeps two
// seconds), so a record that recent is read again on every List.
const listSettle = 5 * time.Second

// listNow is List's clock for the settle window, compared with file write
// times; tests move it.
var listNow = time.Now

// listCache retains the decoded record under the held file's identity and
// change stamp. Directory replacement or source recovery fences all rows.
type listCache struct {
	mu         sync.Mutex
	rows       map[string]listRow
	directory  os.FileInfo
	hub        *changeHub
	generation uint64
	epoch      uint64
	started    uint64
	adopted    uint64
}

type listRow struct {
	fileStamp string
	record    *Record // never handed out; List returns clones
	stamp     recordStamp
}

func (c *listCache) start() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.started++
	return c.started
}

func (c *listCache) begin(order uint64, read changeRead, directory os.FileInfo) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if order < c.adopted || c.hub == read.hub && read.cacheGeneration < c.generation {
		return 0
	}
	c.adopted = order
	if c.directory == nil || !os.SameFile(c.directory, directory) || c.hub != read.hub || c.generation != read.cacheGeneration {
		c.rows = nil
		c.directory, c.hub, c.generation = directory, read.hub, read.cacheGeneration
		c.epoch++
	}
	return c.epoch
}

func (c *listCache) cached(order, epoch uint64, id, fileStamp string) (*Record, recordStamp) {
	if fileStamp == "" {
		return nil, recordStamp{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	row, ok := c.rows[id]
	if epoch == 0 || epoch != c.epoch || order != c.adopted || !ok || row.fileStamp != fileStamp {
		return nil, recordStamp{}
	}
	return row.record.clone(), row.stamp
}

// remember accepts a settled stamp checked on the same handle before and
// after its bytes were read.
func (c *listCache) remember(order, epoch uint64, id, fileStamp string, r *Record, stamp recordStamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch == 0 || epoch != c.epoch || order != c.adopted {
		return
	}
	if c.rows == nil {
		c.rows = map[string]listRow{}
	}
	c.rows[id] = listRow{fileStamp: fileStamp, record: r.clone(), stamp: stamp}
}

// keep drops the rows of records no longer listed.
func (c *listCache) keep(order, epoch uint64, listed []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch == 0 || epoch != c.epoch || order != c.adopted {
		return
	}
	for id := range c.rows {
		if _, found := slices.BinarySearch(listed, id); !found {
			delete(c.rows, id)
		}
	}
}

func (c *listCache) recordRead(id string, stamp recordStamp, missing bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if row, ok := c.rows[id]; ok && (missing || row.stamp != stamp) {
		delete(c.rows, id)
		c.epoch++
	}
}

// clone is a deep copy: a caller may edit the record List returned without
// touching the cached one or another caller's copy.
func (r *Record) clone() *Record {
	if r == nil {
		return nil
	}
	c := *r
	c.Content = slices.Clone(r.Content)
	c.Critical = slices.Clone(r.Critical)
	c.Requires = slices.Clone(r.Requires)
	c.Spec = cloneRaw(r.Spec)
	c.Checkpoint = cloneRaw(r.Checkpoint)
	if r.Envelope != nil {
		e := *r.Envelope
		e.Actions = slices.Clone(r.Envelope.Actions)
		c.Envelope = &e
	}
	if r.Progress.Step != nil {
		s := *r.Progress.Step
		c.Progress.Step = &s
	}
	if r.Lease.Recall != nil {
		v := *r.Lease.Recall
		c.Lease.Recall = &v
	}
	if r.Delegation != nil {
		d := *r.Delegation
		c.Delegation = &d
	}
	if r.Intent != nil {
		i := *r.Intent
		c.Intent = &i
	}
	if r.Extensions != nil {
		c.Extensions = maps.Clone(r.Extensions)
		for k, v := range c.Extensions {
			c.Extensions[k] = cloneRaw(v)
		}
	}
	return &c
}

func cloneRaw(b json.RawMessage) json.RawMessage {
	if b == nil {
		return nil
	}
	return slices.Clone(b)
}
