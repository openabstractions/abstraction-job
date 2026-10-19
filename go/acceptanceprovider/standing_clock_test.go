package acceptanceprovider

import (
	"context"
	"sync"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// idleExecutor serves nothing and returns when its context ends.
type idleExecutor struct{ testExecutor }

func (idleExecutor) Serve(ctx context.Context, _ job.Store) error {
	<-ctx.Done()
	return nil
}

// JOB-A18: a recheck pass the provider's clock started returns before
// Execute does. Execute does not return while the clock's decision is still
// out, and once it returns the store is written no more.
func TestExecuteWaitsForItsClocksRecheckPass(t *testing.T) {
	p, err := OpenWithExecutor(t.TempDir(), "logical-owner", idleExecutor{testExecutor{profile: "idle-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	binding := localBinding(t)
	receipt := accept(t, p.BindBinding(binding), submission(p, "clock"))
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	p.SetStanding(func(context.Context, AuthenticatedSubject, string) (string, error) {
		once.Do(func() { close(entered) })
		<-release
		return "rights:denied", nil
	})
	p.standing.interval = 10 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		//unchecked: the idle executor returns nil when its context ends
		_ = p.Execute(ctx)
	}()
	<-entered
	cancel()
	select {
	case <-returned:
		t.Fatal("Execute returned while its clock's recheck was still deciding")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-returned
	before, err := p.store.Load(receipt.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	after, err := p.store.Load(receipt.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	if !after.UpdatedAt.Equal(before.UpdatedAt.Time) || after.State != before.State {
		t.Fatalf("the store was written after Execute returned: %+v then %+v", before, after)
	}
}

// standingQuietSpan is how long the test watches a sleeping standing clock:
// twenty of the test's 10 ms intervals, so a clock that kept running would
// pass many times inside it.
const standingQuietSpan = 200 * time.Millisecond

// Once every operation it knows has ended, the standing clock sleeps: no
// decision and no store read until another operation is accepted, which the
// clock then decides.
func TestStandingClockSleepsWhenEveryOperationEnded(t *testing.T) {
	p, err := OpenWithExecutor(t.TempDir(), "logical-owner", idleExecutor{testExecutor{profile: "idle-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	var decisions sync.Map
	p.SetStanding(func(_ context.Context, _ AuthenticatedSubject, operation string) (string, error) {
		n, _ := decisions.LoadOrStore(operation, new(int))
		*n.(*int)++
		return "rights:denied", nil
	})
	p.standing.interval = 10 * time.Millisecond
	count := func() int {
		total := 0
		decisions.Range(func(_, n any) bool { total += *n.(*int); return true })
		return total
	}
	binding := localBinding(t)
	ended := func(id string) {
		t.Helper()
		// The test binary's deadline bounds this wait.
		for {
			if record, err := p.store.Load(id); err == nil && record.State.Terminal() {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	first := accept(t, p.BindBinding(binding), submission(p, "first"))
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		//unchecked: the idle executor returns nil when its context ends
		_ = p.Execute(ctx)
	}()
	defer func() { cancel(); <-returned }()
	ended(first.OperationID)
	// One more pass sees the end; then the clock sleeps.
	time.Sleep(50 * time.Millisecond)
	before, passes := count(), p.standing.passes.Load()
	time.Sleep(standingQuietSpan)
	if after := count(); after != before {
		t.Fatalf("the clock decided %d more times with every operation ended", after-before)
	}
	if more := p.standing.passes.Load() - passes; more != 0 {
		t.Fatalf("the clock ran %d more passes with every operation ended", more)
	}
	second := accept(t, p.BindBinding(binding), submission(p, "second"))
	ended(second.OperationID)
}
