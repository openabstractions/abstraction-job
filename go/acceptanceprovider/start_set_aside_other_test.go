//go:build !windows

package acceptanceprovider

import (
	"os"
	"testing"
)

// holdJournalUnreadable removes every permission from the journal, so a read
// of it is denied until release. A superuser reads it anyway and skips.
func holdJournalUnreadable(t *testing.T, path string) (release func()) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("a superuser reads a file with no permissions")
	}
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	restored := false
	release = func() {
		if !restored {
			restored = true
			if err := os.Chmod(path, 0o600); err != nil {
				t.Error(err)
			}
		}
	}
	t.Cleanup(release)
	return release
}
