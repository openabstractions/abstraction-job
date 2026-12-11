package acceptanceprovider

import (
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// inventoryFollower long-polls one inventory observe the way the Panel does:
// each answer is one call, and changed continues from its cursor.
type inventoryFollower struct {
	calls   atomic.Int32
	answers chan api.InventoryObservation
}

func followInventory(t *testing.T, observe func(after string, wait int64) (api.InventoryObservation, error), after string) *inventoryFollower {
	t.Helper()
	f := &inventoryFollower{answers: make(chan api.InventoryObservation, 16)}
	go func() {
		for t.Context().Err() == nil {
			f.calls.Add(1)
			o, err := observe(after, 30000)
			if err != nil || t.Context().Err() != nil {
				return
			}
			f.answers <- o
			if o.Outcome != api.InventoryObservationOutcomeChanged && o.Outcome != api.InventoryObservationOutcomeUnchanged {
				return
			}
			after = o.Next
		}
	}()
	return f
}

// change makes one change while the follower waits and expects exactly one
// answer for it, or none when quiet is true.
func (f *inventoryFollower) change(t *testing.T, p *Provider, quiet bool, do func()) {
	t.Helper()
	_, gate := p.workObservationSource()
	awaitWorkWaiter(t, gate)
	before := f.calls.Load()
	do()
	if quiet {
		select {
		case o := <-f.answers:
			t.Fatalf("a change outside the listing answered %+v", o)
		case <-time.After(300 * time.Millisecond):
		}
		if f.calls.Load() != before {
			t.Fatal("a change outside the listing started a read")
		}
		return
	}
	select {
	case o := <-f.answers:
		if o.Outcome != api.InventoryObservationOutcomeChanged {
			t.Fatalf("answer %+v", o)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the change did not wake the observe")
	}
	awaitWorkWaiter(t, gate)
	if got := f.calls.Load(); got != before+1 {
		t.Fatalf("one change took %d long-polls", got-before)
	}
	select {
	case o := <-f.answers:
		t.Fatalf("a second answer for one change %+v", o)
	default:
	}
}

// JOB-N4: ObserveInventory answers one long-poll per change of the caller's
// own listing and none for another scope's work, through the generated
// client and the provider's dispatch.
func TestObserveInventoryOneLongPollPerChange(t *testing.T) {
	root := t.TempDir()
	p := openTest(t, root)
	alice := api.NewJobInventoryClient(frames{p, "alice", granting(accessAllowed)})
	first, err := alice.ObserveInventory("", 0)
	if err != nil || first.Outcome != api.InventoryObservationOutcomeChanged || first.Next == "" {
		t.Fatal(first, err)
	}
	quiet, err := alice.ObserveInventory(first.Next, 10)
	if err != nil || quiet.Outcome != api.InventoryObservationOutcomeUnchanged || quiet.Next != first.Next {
		t.Fatal(quiet, err)
	}
	follower := followInventory(t, alice.ObserveInventory, first.Next)
	s := submission(p, "listed")
	var receipt api.Receipt
	follower.change(t, p, false, func() { receipt = accept(t, p.Bind("alice"), s) })
	var claim *job.Record
	follower.change(t, p, false, func() {
		claim, err = p.store.Claim(receipt.OperationID, "worker", time.Minute)
		if err != nil {
			t.Error(err)
		}
	})
	follower.change(t, p, false, func() {
		if _, err := p.store.Update(claim.ID, claim.Lease.Epoch, func(r *job.Record) error { r.Progress.Done = 1; return nil }); err != nil {
			t.Error(err)
		}
	})
	follower.change(t, p, true, func() { accept(t, p.Bind("bob"), submission(p, "elsewhere")) })
	follower.change(t, p, true, func() {
		if _, err := p.store.Renew(claim.ID, claim.Lease.Epoch, time.Minute); err != nil {
			t.Error(err)
		}
	})

	now, _ := alice.ObserveInventory("", 0)
	bob := api.NewJobInventoryClient(frames{p, "bob", granting(accessAllowed)})
	if foreign, err := bob.ObserveInventory(now.Next, 0); err != nil || foreign.Outcome != api.InventoryObservationOutcomeGap || foreign.Next != now.Next {
		t.Fatal("another caller's cursor", foreign, err)
	}
	restarted := api.NewJobInventoryClient(frames{openTest(t, root), "alice", granting(accessAllowed)})
	if gap, err := restarted.ObserveInventory(now.Next, 0); err != nil || gap.Outcome != api.InventoryObservationOutcomeGap || gap.Next != now.Next {
		t.Fatal("another instance's cursor", gap, err)
	}
	if bad, err := alice.ObserveInventory("malformed", 0); err != nil || bad.Outcome != api.InventoryObservationOutcomeInvalid || bad.Next != "" {
		t.Fatal(bad, err)
	}
	if refused, err := api.NewJobInventoryClient(frames{p, "alice", granting(accessUnavailable)}).ObserveInventory(now.Next, 0); err != nil || refused.Outcome != api.InventoryObservationOutcomeUnavailable || refused.Next != "" {
		t.Fatal(refused, err)
	}
}

// JOB-N4: ObserveAccountInventory follows every scope's work under its rule,
// rechecked after each wake, with one long-poll per change.
func TestObserveAccountInventoryOneLongPollPerChangeAndRecheck(t *testing.T) {
	p := openTest(t, t.TempDir())
	var allowed atomic.Bool
	allowed.Store(true)
	var asked atomic.Value
	permit := func(service, method, _ string) access {
		if service == OperatorService {
			asked.Store(method)
		}
		if allowed.Load() {
			return accessAllowed
		}
		return accessDenied
	}
	operator := api.NewJobOperatorClient(frames{p, "panel", permit})
	first, err := operator.ObserveAccountInventory("", 0)
	if err != nil || first.Outcome != api.InventoryObservationOutcomeChanged || first.Next == "" {
		t.Fatal(first, err)
	}
	if asked.Load() != "ObserveAccountInventory" {
		t.Fatal("decided as", asked.Load())
	}
	follower := followInventory(t, operator.ObserveAccountInventory, first.Next)
	follower.change(t, p, false, func() { accept(t, p.Bind("alice"), submission(p, "a")) })
	var bobs api.Receipt
	follower.change(t, p, false, func() { bobs = accept(t, p.Bind("bob"), submission(p, "b")) })
	follower.change(t, p, false, func() {
		if _, err := p.store.SetIntent(bobs.OperationID, job.WantCancel, "panel"); err != nil {
			t.Error(err)
		}
	})

	_, gate := p.workObservationSource()
	awaitWorkWaiter(t, gate)
	allowed.Store(false)
	accept(t, p.Bind("alice"), submission(p, "after-refusal"))
	select {
	case o := <-follower.answers:
		if o.Outcome != api.InventoryObservationOutcomeForbidden || o.Next != "" {
			t.Fatal("a withdrawn rule answered", o)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the recheck did not end the wait")
	}
	if gate.Waiting() != 0 {
		t.Fatal("waiter leaked")
	}
	other := api.NewJobInventoryClient(frames{p, "panel", granting(accessAllowed)})
	if own, err := other.ObserveInventory(first.Next, 0); err != nil || own.Outcome != api.InventoryObservationOutcomeGap {
		t.Fatal("an account cursor continued the own listing", own, err)
	}
}
