package acceptanceprovider

import (
	"os"
	"syscall"
	"testing"
)

// holdJournalUnreadable opens the journal with no sharing, so every other
// open of it fails with a sharing violation until release.
func holdJournalUnreadable(t *testing.T, path string) (release func()) {
	t.Helper()
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := syscall.CreateFile(name, syscall.GENERIC_READ, 0, nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	release = func() {
		if !closed {
			closed = true
			if err := syscall.CloseHandle(h); err != nil {
				t.Error(err)
			}
		}
	}
	t.Cleanup(release)
	if f, err := os.Open(path); err == nil {
		f.Close()
		release()
		t.Skip("this process opens a file past a handle that shares nothing")
	}
	return release
}
