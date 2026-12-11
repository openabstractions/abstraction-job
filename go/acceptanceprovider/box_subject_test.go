package acceptanceprovider

import (
	"path/filepath"
	"testing"
)

// TestABoxedBindingIsItsBox: a local binding of a boxed caller names its box
// as program and observation and holds the box's scope, which no image's
// scope equals; a binding that mixes a box with an image is invalid.
func TestABoxedBindingIsItsBox(t *testing.T) {
	image := filepath.Join(t.TempDir(), "node.exe")
	const boxA, boxB = "box:node-app/0123456789abcdef", "box:node-app/fedcba9876543210"
	imageScope, err := LocalSubjectScope("windows", "owner", image)
	if err != nil {
		t.Fatal(err)
	}
	scopes := map[string]bool{imageScope: true}
	for _, subject := range []string{boxA, boxB} {
		scope, err := LocalSubjectScope("windows", "owner", subject)
		if err != nil || scopes[scope] {
			t.Fatalf("%s scope %s: %v", subject, scope, err)
		}
		scopes[scope] = true
		b := Binding{Scope: scope, Origin: "local", Subject: &AuthenticatedSubject{AccountKind: "windows", Account: "owner", Executable: subject, Program: subject}}
		if err := b.valid(); err != nil {
			t.Fatalf("%s: %v", subject, err)
		}
		for _, mixed := range []AuthenticatedSubject{{AccountKind: "windows", Account: "owner", Executable: image, Program: subject},
			{AccountKind: "windows", Account: "owner", Executable: subject, Program: image}} {
			if err := (Binding{Scope: scope, Origin: "local", Subject: &mixed}).valid(); err == nil {
				t.Fatalf("a binding mixing %s with an image was valid", subject)
			}
		}
	}
	if _, err := LocalSubjectScope("windows", "owner", "box:node-app"); err == nil {
		t.Fatal("an app-level box subject named a job owner")
	}
}
