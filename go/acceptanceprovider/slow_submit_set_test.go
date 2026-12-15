package acceptanceprovider

import (
	"context"
	"runtime"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// A set whose acceptance takes four times the receivers' stalled-I/O limit
// is accepted: the limit measures stalled bytes, and the call's time is the
// caller's.
func TestSlowSubmitSetCompletes(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("program proof is refused on this platform before any policy runs")
	}
	defer listen.SetIOIdle(25 * time.Millisecond)()
	p, root := openSetProvider(t)
	slow := func(ctx context.Context, _ *identity.Peer, _, method string) error {
		if method != "SubmitSet" {
			return nil
		}
		select {
		case <-time.After(slowSubmit()):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := methodExchange(t, p, slow, func(transport listen.FrameClient) {
		v, err := api.NewRecoverableAcceptanceClient(transport).SubmitSet(api.JobSet{Members: []api.SetMember{member(p, "slow", `{}`)}})
		if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted || len(v.Receipts) != 1 {
			t.Fatalf("slow set: %+v %v", v, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if jobs(t, root) != 1 {
		t.Fatal("the slow set admitted no job")
	}
}

// slowSubmit outlasts four idle periods of the connection, so a submit this
// slow must be kept alive by the provider rather than by the reader.
func slowSubmit() time.Duration { return 4 * listen.IOIdle() }
