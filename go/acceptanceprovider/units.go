package acceptanceprovider

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Units of work (ruling 2026-11-23, CONTRACT.md JOB-Y10): the account-wide
// listing shows one entry per unit. An operation with no parent and no group
// is a unit with its descendants; the parentless members of one group form
// one unit with theirs; an operation with a parent belongs to its root's
// unit.

// unitBudget is the number of records one ListAccountUnits call reads,
// counting every node of every unit it reports.
const unitBudget = 256

// accountUnit names one unit: its head and its depth-0 operations, in
// operation id order. group is the id of the group that formed it.
type accountUnit struct {
	head  string
	group string
	roots []string
}

// unitRoot follows parent links from op through operations this provider
// holds and returns the first one whose parent it does not hold.
func (p *Provider) unitRoot(op string) (string, journalSubject, bool) {
	p.subjectsMu.RLock()
	defer p.subjectsMu.RUnlock()
	s, ok := p.subjects[op]
	if !ok {
		return "", journalSubject{}, false
	}
	for steps := 0; s.parent != "" && steps < MaxTreeNodes; steps++ {
		parent, held := p.subjects[s.parent]
		if !held {
			break
		}
		op, s = s.parent, parent
	}
	return op, s, true
}

// resolveUnit finds the unit holding op from the provider's index; it reads
// no record.
func (p *Provider) resolveUnit(op string) (accountUnit, bool) {
	root, s, held := p.unitRoot(op)
	if !held {
		return accountUnit{}, false
	}
	if s.group == "" {
		return accountUnit{head: root, roots: []string{root}}, true
	}
	p.subjectsMu.RLock()
	members := slices.Clone(p.groups[s.group])
	p.subjectsMu.RUnlock()
	roots := []string{root}
	for _, m := range members {
		if r, _, ok := p.unitRoot(m); ok && r == m && m != root {
			roots = append(roots, m)
		}
	}
	sort.Strings(roots)
	return accountUnit{head: roots[0], group: s.group, roots: roots}, true
}

// unitFailureLimit bounds a failure diagnostic in a unit or its nodes, as
// the account listing bounds a snapshot's.
const unitFailureLimit = 4096

func boundedFailure(f *api.WorkFailure) *api.WorkFailure {
	if f == nil || len(f.Message) <= unitFailureLimit {
		return f
	}
	c := *f
	c.Message = "operation failure diagnostic exceeds inventory limit"
	return &c
}

// accountOperation returns the journal and viewed record of any published
// operation this provider holds, whichever scope accepted it.
func (p *Provider) accountOperation(op string) (*journal, *job.Record, bool) {
	if p.crashPoint("unit-read") != nil {
		return nil, nil, false
	}
	p.subjectsMu.RLock()
	s, found := p.subjects[op]
	p.subjectsMu.RUnlock()
	if !found {
		return nil, nil, false
	}
	j, err := p.indexedJournal(op, s)
	if err != nil || j.Phase != "published" {
		return nil, nil, false
	}
	r, err := p.loadOperationRecord(op)
	if err != nil || validateOperationRecord(j, r) != nil {
		return nil, nil, false
	}
	return j, p.view(r), true
}

// childrenSorted lists the operations naming op as their parent, by id.
func (p *Provider) childrenSorted(op string) []string {
	p.subjectsMu.RLock()
	ids := slices.Clone(p.children[op])
	p.subjectsMu.RUnlock()
	sort.Strings(ids)
	return ids
}

// buildUnit reads a unit's nodes depth first, at most limit of them, and its
// fields [JOB-Y10]. It reports false when the head cannot be read. A unit
// holding more nodes than limit reads complete false.
func (p *Provider) buildUnit(u accountUnit, limit int) (api.WorkUnit, []api.TreeNode, bool) {
	unit, nodes, _, ok := p.buildUnitRecords(u, limit)
	return unit, nodes, ok
}

// buildUnitRecords is buildUnit with the viewed record of each node, in the
// nodes' order.
func (p *Provider) buildUnitRecords(u accountUnit, limit int) (api.WorkUnit, []api.TreeNode, []*job.Record, bool) {
	limit = max(1, min(limit, MaxTreeNodes))
	type member struct {
		j *journal
		r *job.Record
		s *api.OperationSnapshot
	}
	members := make([]member, 0, len(u.roots))
	for _, id := range u.roots {
		j, r, ok := p.accountOperation(id)
		if !ok {
			if id == u.head {
				return api.WorkUnit{}, nil, nil, false
			}
			continue
		}
		s := operationSnapshot(j, r, p.executor, j.ResultLost)
		s.Failure = boundedFailure(s.Failure)
		members = append(members, member{j, r, s})
	}
	nodes := []api.TreeNode{}
	records := []*job.Record{}
	complete := true
	visited := map[string]bool{}
	var walk func(j *journal, r *job.Record, s *api.OperationSnapshot, parent string, depth int64)
	walk = func(j *journal, r *job.Record, s *api.OperationSnapshot, parent string, depth int64) {
		if visited[r.ID] {
			return
		}
		if len(nodes) == limit {
			complete = false
			return
		}
		visited[r.ID] = true
		nodes = append(nodes, api.TreeNode{Snapshot: *s, Parent: parent, Group: r.GroupID(), Depth: depth})
		records = append(records, r)
		for _, child := range p.childrenSorted(r.ID) {
			if len(nodes) == limit {
				complete = false
				return
			}
			cj, cr, ok := p.accountOperation(child)
			if ok {
				s := operationSnapshot(cj, cr, p.executor, cj.ResultLost)
				s.Failure = boundedFailure(s.Failure)
				walk(cj, cr, s, r.ID, depth+1)
			}
		}
	}
	for _, m := range members {
		walk(m.j, m.r, m.s, "", 0)
	}
	unit := api.WorkUnit{Head: u.head, Group: u.group != "", Progress: rollUp(nodes), Operations: int64(len(nodes)), Complete: complete}
	head := members[0].s
	if u.group == "" {
		unit.State, unit.CancellationRequested, unit.Label, unit.Waiting, unit.Failure = head.State, head.CancellationRequested, head.Label, head.Waiting, head.Failure
		return unit, nodes, records, true
	}
	// A group record that cannot be read reads open, as view does, with one
	// log line naming the group.
	g, err := p.readGroup(u.group)
	if err != nil {
		p.reportError(fmt.Errorf("acceptance: group %s unreadable; its unit reads open: %w", u.group, err))
		g = &groupRecord{ID: u.group, State: groupOpen}
	}
	unit.Label = g.Label
	if unit.Label == "" {
		unit.Label = head.Label
	}
	started, cancelled := false, false
	for _, m := range members {
		unit.CancellationRequested = unit.CancellationRequested || m.s.CancellationRequested
		started = started || m.s.State != api.WorkStatePending
		// A cancel the provider cascaded after a member failed is not a
		// caller's cancellation [JOB-Y9].
		cancelled = cancelled || m.r.Intent != nil && m.r.Intent.Want == job.WantCancel && m.r.Intent.By != treeIntentBy
	}
	switch g.State {
	case groupCommitted:
		unit.State = api.WorkStateComplete
	case groupFailed:
		unit.State = api.WorkStateFailed
		if cancelled {
			unit.State = api.WorkStateCancelled
		}
	default:
		unit.State = api.WorkStatePending
		if started {
			unit.State = api.WorkStateRunning
		}
	}
	for _, m := range members {
		switch m.s.State {
		case api.WorkStateComplete, api.WorkStateFailed, api.WorkStateCancelled:
			continue
		}
		if m.s.Waiting == "group:staged" {
			continue
		}
		unit.Waiting = m.s.Waiting
		break
	}
	if unit.State == api.WorkStateFailed {
		for _, m := range members {
			if m.s.Failure != nil && m.s.Failure.Cause != api.FailureCauseDependency {
				unit.Failure = m.s.Failure
				break
			}
		}
	}
	return unit, nodes, records, true
}

// readAccountUnit answers ReadAccountUnit for a permitted caller.
func (b *bound) readAccountUnit(op string) api.WorkTree {
	p := b.provider
	u, held := p.resolveUnit(op)
	if !held {
		return api.WorkTree{Outcome: api.ObservationOutcomeUnknown, Nodes: []api.TreeNode{}}
	}
	unit, nodes, ok := p.buildUnit(u, MaxTreeNodes)
	if !ok {
		return api.WorkTree{Outcome: api.ObservationOutcomeUnavailable, Nodes: []api.TreeNode{}}
	}
	return api.WorkTree{Outcome: api.ObservationOutcomeObserved, Progress: unit.Progress, Nodes: nodes, Complete: unit.Complete}
}

func unitRefusal(outcome api.InventoryOutcome) api.WorkUnitPage {
	return api.WorkUnitPage{Outcome: outcome, Units: []api.WorkUnit{}}
}

// listUnits enumerates every scope's units, each once at its head, in the
// directory's weak traversal order [JOB-Y10]. Each call reads at most
// unitBudget records: every scanned journal counts one, and a unit counts each
// of its nodes. A page ends at a unit boundary. A unit the budget cannot hold
// is the next call's first, read up to MaxTreeNodes, so every unit is
// reported.
func (b *bound) listUnits(cursor string, limit int64) (api.WorkUnitPage, error) {
	page := api.WorkUnitPage{Outcome: api.InventoryOutcomePage, Units: []api.WorkUnit{}}
	bytesUsed := 0
	outcome, replay := b.scanUnits("", cursor, limit, func(u accountUnit, unit api.WorkUnit, _ []api.TreeNode, _ []*job.Record) (int, bool, error) {
		encoded, err := json.Marshal(unit)
		if err != nil {
			return 0, false, err
		}
		if len(page.Units) > 0 && bytesUsed+len(encoded) > inventoryPageBytes {
			return 0, false, errPageFull
		}
		bytesUsed += len(encoded)
		page.Units = append(page.Units, unit)
		return len(encoded), true, nil
	}, func(next string, complete bool) any {
		page.Next, page.Complete = next, complete
		return page
	})
	switch {
	case replay != nil:
		var cached api.WorkUnitPage
		_ = json.Unmarshal(replay, &cached)
		return cached, nil
	case outcome != api.InventoryOutcomePage:
		return unitRefusal(outcome), nil
	}
	return page, nil
}

// errPageFull ends a page before a unit whose bytes would pass the page's
// encoded budget; that unit is the next call's first.
var errPageFull = errors.New("acceptance: page full")

// scanUnits enumerates every scope's units, each once at its head, in the
// directory's weak traversal order, for one listing: "" for the job's own
// [JOB-Y10], or a kind's operator listing (KindOperatorServer). take is
// given each unit with its nodes and records and reports whether it kept
// it; a unit it leaves out still counts against the budget. Each call reads
// at most unitBudget records: every scanned journal counts one, and a unit
// counts each of its nodes. A page ends at a unit boundary, and a unit the
// budget cannot hold is the next call's first, read up to MaxTreeNodes, so
// every unit is reported. take returning errPageFull ends the page before
// that unit. finish receives the next cursor and completeness and returns
// the page to cache for a lost reply. A replayed page comes back as replay.
func (b *bound) scanUnits(listing, cursor string, limit int64, take func(accountUnit, api.WorkUnit, []api.TreeNode, []*job.Record) (int, bool, error), finish func(next string, complete bool) any) (api.InventoryOutcome, []byte) {
	if b.scope == "" {
		return api.InventoryOutcomeForbidden, nil
	}
	if limit < 1 || limit > 64 || len(cursor) > 128 {
		return api.InventoryOutcomeInvalid, nil
	}
	p := b.provider
	sessionScope, ok := b.inventorySessionScope()
	if !ok {
		return api.InventoryOutcomeUnavailable, nil
	}
	p.inventory.mu.Lock()
	defer p.inventory.mu.Unlock()
	s, replay, refused := p.listingSessionFor(cursor, sessionScope, true, true, listing, limit)
	if refused != 0 {
		return refused, nil
	}
	if replay != nil {
		return api.InventoryOutcomePage, replay
	}
	fail := func() (api.InventoryOutcome, []byte) {
		p.inventoryDrop(s)
		return api.InventoryOutcomeUnavailable, nil
	}
	used, kept := 0, 0
	complete := false
	remaining := int64(inventoryReadBytes)
	for used < unitBudget && kept < int(limit) {
		head := s.pendingHead
		s.pendingHead = ""
		scanned := head == ""
		if scanned {
			// Two maximum bounded files must fit before consuming the next entry.
			if remaining < 2*(4*MaxSpecBytes+16385) {
				break
			}
			entries, err := s.dir.ReadDir(1)
			if err == io.EOF {
				complete = true
				break
			}
			if err != nil {
				return fail()
			}
			used++
			if p.crashPoint("unit-scan") != nil {
				return fail()
			}
			entry := entries[0]
			if !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			path := filepath.Join(p.requests(), entry.Name())
			data, err := inventoryRead(path, &remaining)
			if err != nil {
				return fail()
			}
			j, err := p.decodeJournal(data)
			if err != nil {
				return fail()
			}
			if filepath.Base(p.requestPath(j.Scope, j.Identity)) != entry.Name() {
				return fail()
			}
			if j.Phase != "published" || j.Receipt == nil {
				continue
			}
			head = j.Receipt.OperationID
		}
		u, held := p.resolveUnit(head)
		if !held || u.head != head {
			continue
		}
		// The head's own journal was counted when it was scanned. A unit
		// reads only what the budget has left; one that needs more waits as
		// the next call's first unit, which may read MaxTreeNodes.
		left := unitBudget - used
		if scanned {
			left++
		}
		if len(u.roots) > left {
			s.pendingHead = head
			break
		}
		unit, nodes, records, ok := p.buildUnitRecords(u, left)
		if !ok {
			p.reportError(fmt.Errorf("acceptance: unit %s unreadable; left out of the account listing", head))
			continue
		}
		if !unit.Complete && left < MaxTreeNodes {
			s.pendingHead = head
			break
		}
		cost := int(unit.Operations)
		if scanned {
			cost--
		}
		_, took, err := take(u, unit, nodes, records)
		if errors.Is(err, errPageFull) {
			s.pendingHead = head
			break
		}
		if err != nil {
			return fail()
		}
		used += cost
		if took {
			kept++
		}
	}
	next := p.inventoryAdvance(s, complete)
	p.inventoryKeep(s, cursor, limit, complete, finish(next, complete))
	return api.InventoryOutcomePage, nil
}
