//go:build oa_identitytest

package acceptanceprovider

import (
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/identitytest"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// A box is never an actor (rights RIGHTS-B1): every operator@1 method
// refuses a boxed caller as forbidden even when the method policy permits
// it, as a rule naming box:<app> would (box admission ruling §3 condition
// 2). The same policy still admits the program outside a box.
func TestBoxedCallerIsNeverAJobOperator(t *testing.T) {
	p := openTest(t, t.TempDir())
	peers := identitytest.New(t,
		identitytest.Facts{User: identity.User{Kind: "windows", SID: "fixture-owner", Container: identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-7", Box: "app/0123456789abcdef"}}, Path: `C:\fixture\app.exe`},
		identitytest.Facts{User: identity.User{Kind: "windows", SID: "fixture-owner"}, Path: `C:\fixture\app.exe`})
	permitted := func(service, method, kind string) access { return accessAllowed }
	operator := func(b Binding) methodOperator {
		return methodOperator{bound: &bound{provider: p, scope: "caller", binding: b}, permit: permitted, decided: true}
	}
	for name, b := range map[string]Binding{
		"peer":    {Scope: "caller", Origin: "local", Peer: peers[0]},
		"subject": {Scope: "caller", Origin: "local", Subject: &AuthenticatedSubject{AccountKind: "windows", Account: "fixture-owner", Executable: "box:app/0123456789abcdef"}},
	} {
		op := operator(b)
		if page, _ := op.ListAccountWork("", 10); page.Outcome != api.InventoryOutcomeForbidden {
			t.Fatalf("%s: boxed ListAccountWork = %v", name, page.Outcome)
		}
		if page, _ := op.ListAccountUnits("", 10); page.Outcome != api.InventoryOutcomeForbidden {
			t.Fatalf("%s: boxed ListAccountUnits = %v", name, page.Outcome)
		}
		if tree, _ := op.ReadAccountUnit("op-1"); tree.Outcome != api.ObservationOutcomeForbidden {
			t.Fatalf("%s: boxed ReadAccountUnit = %v", name, tree.Outcome)
		}
		if cancel, _ := op.CancelOperation("op-1"); cancel.Outcome != api.OperatorCancellationOutcomeForbidden {
			t.Fatalf("%s: boxed CancelOperation = %v", name, cancel.Outcome)
		}
	}
	if page, _ := operator(Binding{Scope: "caller", Origin: "local", Peer: peers[1]}).ListAccountWork("", 10); page.Outcome == api.InventoryOutcomeForbidden {
		t.Fatal("the unboxed operator was refused")
	}
}
