package job

import (
	"context"
	"strconv"
	"strings"
	"time"
)

// Notice is the present of one kind's jobs, and whether it has stopped moving.
// Unavailable says the store could not be read: Records is the last good read
// and Unread the time since it.
type Notice struct {
	Records     []*Record
	Quiet       bool
	Silence     time.Duration
	Unavailable bool
	Unread      time.Duration
}

// Subscription is a live view of the jobs of one kind. Records is what was true
// at the last read; the processes doing this work are not this one, so re-read
// rather than cache across a decision.
//
// Next and Changes are two spellings of one stream: drive a subscription with
// one of them, not both.
type Subscription interface {
	Records() []*Record
	Next(ctx context.Context) (Notice, error)
	Changes() <-chan []*Record
	Close() error
}

// Watchable is an optional capability: a binding that can say when something
// changed instead of being asked. FileStore is one: its writes in this process
// announce themselves, and another process's writes reach it through the
// record folder's notification (changes.go). A store with neither is read
// when a caller asks for a fresh observation.
type Watchable interface {
	Subscribe(kind string) (Subscription, error)
}

// Watch is WatchQuiet without a budget: it reports change and never silence.
func Watch(s Store, kind string) Subscription { return WatchQuiet(s, kind, 0) }

// WatchQuiet reports the jobs of one kind, and reports quiet once nothing
// visible has changed for budget.
//
// kind is required. A store holds every kind of work on the machine, and
// selecting on Kind, which this layer owns, is what keeps Spec, which it does
// not, opaque.
func WatchQuiet(s Store, kind string, budget time.Duration) Subscription {
	if c, ok := s.(changing); ok {
		return watchChanges(s, kind, budget, c.WatchChanges())
	}
	if w, ok := s.(Watchable); ok {
		if sub, err := w.Subscribe(kind); err == nil {
			return sub
		}
	}
	return watchChanges(s, kind, budget, WatchChanges(s))
}

func snapshotOf(rs []*Record) []*Record {
	out := make([]*Record, len(rs))
	copy(out, rs)
	return out
}

// fingerprint is what "changed" means: identity, state, progress, owner and
// error. Not UpdatedAt — a lease renewal moves it and nothing a person can
// see, and a view that redraws on every heartbeat flickers.
func fingerprint(rs []*Record) string {
	var b strings.Builder
	for _, r := range rs {
		b.WriteString(r.ID)
		b.WriteByte('|')
		b.WriteString(string(r.State))
		b.WriteByte('|')
		b.WriteString(strconv.FormatInt(r.Progress.Done, 10))
		b.WriteByte('/')
		b.WriteString(strconv.FormatInt(r.Progress.Total, 10))
		b.WriteByte('|')
		b.WriteString(r.Lease.Owner)
		b.WriteByte('|')
		b.WriteString(r.Error)
		b.WriteByte('\n')
	}
	return b.String()
}
