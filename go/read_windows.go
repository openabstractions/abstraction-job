package job

import (
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/openabstractions/abstraction-identity/go/recordfile"
)

// The SMB redirector keeps a closed file's server handle open and hands it to
// the next open it can serve, so a record the far side renamed over is read
// from the old inode until that handle idles out: 154 s in a supervisor
// polling every 10 s, indefinitely at 1 s, and a fresh process on the same PC
// reads through the same handle. Only an open the cached handle cannot serve
// sends a new CREATE, so consecutive opens of one record ask for different
// access.
var lastOpenWasRW sync.Map

// openRecord opens a job record with delete sharing, so a writer's replace
// never waits for this read and the read keeps the previous record.
func openRecord(path string) (*os.File, error) {
	was, _ := lastOpenWasRW.LoadOrStore(path, false)
	lastOpenWasRW.Store(path, !was.(bool))
	if was.(bool) {
		return openRecordEntry(path, false)
	}
	f, err := openRecordEntry(path, true)
	if err != nil {
		f, err = openRecordEntry(path, false)
	}
	return f, err
}

// openRecordEntry follows a link at the record's name only inside the
// record's folder.
func openRecordEntry(path string, write bool) (*os.File, error) {
	f, err := recordfile.OpenEntry(path, write)
	if !errors.Is(err, recordfile.ErrLink) {
		return f, err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if write {
		return root.OpenFile(filepath.Base(path), os.O_RDWR, 0)
	}
	return root.Open(filepath.Base(path))
}
