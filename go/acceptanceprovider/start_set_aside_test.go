package acceptanceprovider

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// setAsideHook records each call of Options.SetAside.
type setAsideHook struct {
	mu    sync.Mutex
	calls map[string]string
}

func (h *setAsideHook) hear(path, reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.calls == nil {
		h.calls = map[string]string{}
	}
	if _, twice := h.calls[path]; twice {
		h.calls[path] = "called twice"
		return
	}
	h.calls[path] = reason
}

func (h *setAsideHook) heard() map[string]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[string]string{}
	for path, reason := range h.calls {
		out[path] = reason
	}
	return out
}

// movedJournal is the one file the unreadable folder holds for a journal.
func movedJournal(t *testing.T, root, path string) string {
	t.Helper()
	stem := strings.TrimSuffix(filepath.Base(path), ".json")
	moved, err := filepath.Glob(filepath.Join(root, "acceptance", "requests", unreadableFolder, stem+"-*Z.json"))
	if err != nil || len(moved) != 1 {
		t.Fatalf("moved journal for %s: %v %v", path, moved, err)
	}
	return moved[0]
}

// A directory standing as a journal, a second journal for an operation
// another journal holds, and a journal whose operation record contradicts it
// each cost only their own operation. The start opens, every good journal's
// work serves, each bad one is moved aside or skipped in place with one log
// line and one SetAside call, and work no readable journal names is held.
func TestStartSetsAsideJournalsItCannotUse(t *testing.T) {
	starts := map[string]func(root string, options ...Options) (*Provider, error){
		"admission": func(root string, options ...Options) (*Provider, error) {
			return Open(root, "logical-owner", options...)
		},
		"managed": func(root string, options ...Options) (*Provider, error) {
			return OpenManaged(root, testExecutor{profile: "test-v1", prefix: "private/"}, options...)
		},
	}
	for name, start := range starts {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			p, err := start(root)
			if err != nil {
				t.Fatal(err)
			}
			good := map[string]string{}
			for _, key := range []string{"good-1", "good-2", "good-3"} {
				good[key] = accept(t, p.Bind("alice"), submission(p, key)).OperationID
			}
			goodPath := p.requestPath("alice", submission(p, "good-1").Identity)

			// (a) A directory named as a journal.
			dirPath := filepath.Join(p.requests(), "x.json")
			if err := os.Mkdir(dirPath, 0o700); err != nil {
				t.Fatal(err)
			}

			// (b) A journal that names good-1's operation. Its key is chosen so
			// the scan reaches it after good-1's journal, which keeps the
			// operation.
			dupKey := ""
			for n := 0; dupKey == ""; n++ {
				key := fmt.Sprintf("duplicate-%d", n)
				if filepath.Base(p.requestPath("bob", submission(p, key).Identity)) > filepath.Base(goodPath) {
					dupKey = key
				}
			}
			dupOp := accept(t, p.Bind("bob"), submission(p, dupKey)).OperationID
			dupPath := p.requestPath("bob", submission(p, dupKey).Identity)
			dupBytes := rewriteJournal(t, dupPath, func(doc map[string]any) {
				doc["Receipt"].(map[string]any)["OperationId"] = good["good-1"]
				if p.executor != nil {
					// Prepared work names its operation; keep it consistent so
					// only the duplicate is wrong.
					work, err := p.executor.Prepare(good["good-1"], "download", submission(p, dupKey).Spec)
					if err != nil {
						t.Fatal(err)
					}
					doc["WorkSpec"] = base64.StdEncoding.EncodeToString(work)
				}
			})

			// (c) A journal whose operation record no longer matches it, so
			// recovery of that operation fails.
			weakOp := accept(t, p.Bind("alice"), submission(p, "weak")).OperationID
			weakPath := p.requestPath("alice", submission(p, "weak").Identity)
			weakJournal, err := os.ReadFile(weakPath)
			if err != nil {
				t.Fatal(err)
			}
			record, err := p.store.Load(weakOp)
			if err != nil {
				t.Fatal(err)
			}
			record.Spec = []byte(`{"source":"changed"}`)
			weakened, err := record.Encode()
			if err != nil {
				t.Fatal(err)
			}
			recordPath := filepath.Join(root, "jobs", weakOp+".json")
			if err := os.WriteFile(recordPath, weakened, 0o600); err != nil {
				t.Fatal(err)
			}

			lines := captureLog(t)
			hook := &setAsideHook{}
			p, err = start(root, Options{SetAside: hook.hear})
			if err != nil {
				t.Fatalf("one bad journal stopped the start: %v", err)
			}

			// Every good journal reconciles and its work claims.
			store := p.executorStore(context.Background())
			for key, id := range good {
				v, err := p.Bind("alice").Reconcile(submission(p, key).Identity)
				if err != nil || v.Receipt == nil || v.Receipt.OperationID != id {
					t.Fatalf("good journal %s lost: %+v %v", key, v, err)
				}
				if _, err := store.Claim(id, "worker", time.Minute); err != nil {
					t.Fatalf("good work %s refused: %v", key, err)
				}
			}
			if owned, err := p.OperationOwnedBy(good["good-1"], "bob"); owned || err != nil {
				t.Fatalf("duplicate journal granted its operation: %v %v", owned, err)
			}

			// Work no readable journal names is held, with no standing rule.
			for _, id := range []string{dupOp, weakOp} {
				if _, err := store.Claim(id, "worker", time.Minute); !errors.Is(err, errStandingUnavailable) {
					t.Fatalf("work without a readable journal claimed: %v", err)
				}
				if owned, _ := p.OperationOwnedBy(id, "alice"); owned {
					t.Fatalf("set-aside journal granted %s", id)
				}
			}
			orphans, _ := store.Orphans()
			for _, r := range orphans {
				if r.ID == dupOp || r.ID == weakOp {
					t.Fatalf("held work offered: %s", r.ID)
				}
			}

			// The directory stays in place; the two journals moved with their
			// bytes, and the operation record is untouched.
			if info, err := os.Lstat(dirPath); err != nil || !info.IsDir() {
				t.Fatalf("directory journal moved: %v", err)
			}
			want := map[string]string{dirPath: dirPath}
			cause := map[string]string{dirPath: "not a regular file", dupPath: "duplicate operation", weakPath: "does not match admission"}
			for path, content := range map[string][]byte{dupPath: dupBytes, weakPath: weakJournal} {
				if _, err := os.Lstat(path); !os.IsNotExist(err) {
					t.Fatalf("journal %s stayed in place: %v", path, err)
				}
				moved := movedJournal(t, root, path)
				if got, err := os.ReadFile(moved); err != nil || !bytes.Equal(got, content) {
					t.Fatalf("moved journal changed: %v", err)
				}
				want[path] = moved
			}
			if got, err := os.ReadFile(recordPath); err != nil || !bytes.Equal(got, weakened) {
				t.Fatalf("operation record rewritten: %v", err)
			}

			// One log line names each, and the hook heard each once, at the
			// place the journal is now.
			heard := hook.heard()
			if len(heard) != len(want) {
				t.Fatalf("hook heard %v, want %d journals", heard, len(want))
			}
			for path, now := range want {
				named := linesNaming(lines.lines(), path)
				if len(named) != 1 || !strings.Contains(named[0], now) || !strings.Contains(named[0], cause[path]) {
					t.Fatalf("want one log line naming %s and %s, got %q", path, now, named)
				}
				reason, ok := heard[now]
				if !ok || !strings.Contains(reason, cause[path]) {
					t.Fatalf("hook for %s: %q %v (heard %v)", now, reason, ok, heard)
				}
			}

			// A second start moves nothing more; the directory is skipped
			// again and the work stays held.
			hook = &setAsideHook{}
			p, err = start(root, Options{SetAside: hook.hear})
			if err != nil {
				t.Fatalf("second start: %v", err)
			}
			if heard := hook.heard(); len(heard) != 1 || heard[dirPath] == "" {
				t.Fatalf("second start heard %v", heard)
			}
			entries, err := os.ReadDir(filepath.Join(root, "acceptance", "requests", unreadableFolder))
			if err != nil || len(entries) != 2 {
				t.Fatalf("unreadable folder after second start: %v %v", entries, err)
			}
			if _, err := p.executorStore(context.Background()).Claim(weakOp, "worker", time.Minute); !errors.Is(err, errStandingUnavailable) {
				t.Fatalf("held work claimed after second start: %v", err)
			}
		})
	}
}

// A journal that cannot be read stays in place and the start skips it and
// holds its work; once it reads again, the next start recovers it.
func TestStartSkipsJournalItCannotRead(t *testing.T) {
	root := t.TempDir()
	p := openTest(t, root)
	goodOp := accept(t, p.Bind("alice"), submission(p, "good")).OperationID
	lockedOp := accept(t, p.Bind("alice"), submission(p, "locked")).OperationID
	lockedPath := p.requestPath("alice", submission(p, "locked").Identity)
	content, err := os.ReadFile(lockedPath)
	if err != nil {
		t.Fatal(err)
	}

	release := holdJournalUnreadable(t, lockedPath)
	lines := captureLog(t)
	hook := &setAsideHook{}
	p, err = Open(root, "logical-owner", Options{SetAside: hook.hear})
	release()
	if err != nil {
		t.Fatalf("one unreadable journal stopped the start: %v", err)
	}
	store := p.executorStore(context.Background())
	if _, err := store.Claim(goodOp, "worker", time.Minute); err != nil {
		t.Fatalf("good work refused: %v", err)
	}
	if _, err := store.Claim(lockedOp, "worker", time.Minute); !errors.Is(err, errStandingUnavailable) {
		t.Fatalf("work of the unread journal claimed: %v", err)
	}
	if got, err := os.ReadFile(lockedPath); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("unread journal moved or changed: %v", err)
	}
	if named := linesNaming(lines.lines(), lockedPath); len(named) != 1 || !strings.Contains(named[0], "stays in place") {
		t.Fatalf("want one log line naming %s, got %q", lockedPath, named)
	}
	if heard := hook.heard(); len(heard) != 1 || heard[lockedPath] == "" {
		t.Fatalf("hook heard %v", heard)
	}

	p = openTest(t, root)
	v, err := p.Bind("alice").Reconcile(submission(p, "locked").Identity)
	if err != nil || v.Receipt == nil || v.Receipt.OperationID != lockedOp {
		t.Fatalf("journal readable again not recovered: %+v %v", v, err)
	}
}
