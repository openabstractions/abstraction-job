//go:build oa_identitytest

package acceptanceprovider

import (
	"os"
	"path/filepath"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/identitytest"
)

// TestAContainedCallerGetsNoLink: the provider links a result for no caller
// in a container, an OA box or any other AppContainer, whatever its account
// (box admission ruling of 2026-11-23, §3).
func TestAContainedCallerGetsNoLink(t *testing.T) {
	image := filepath.Join(t.TempDir(), "node.exe")
	if err := os.WriteFile(image, []byte("inert"), 0o600); err != nil {
		t.Fatal(err)
	}
	self, err := selfUser()
	if err != nil {
		t.Skipf("no own identity here: %v", err)
	}
	boxed, other := self, self
	boxed.Container = identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-7", Box: "node-app/0123456789abcdef"}
	other.Container = identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-8"}
	peers := identitytest.New(t, identitytest.Facts{User: boxed, Path: image}, identitytest.Facts{User: other, Path: image})
	for i, peer := range peers {
		if err := SameAuthority(peer, ""); err == nil {
			t.Fatalf("contained caller %d was linked for", i)
		}
	}
}
