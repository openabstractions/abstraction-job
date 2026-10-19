package acceptanceprovider

import (
	"fmt"
	"testing"

	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// A kind's listing of units keeps the job's 256-record budget: units it
// leaves out count, pages that kept nothing still advance, and the one unit
// it keeps after 300 others is reported once. Its cursor continues no other
// listing, and theirs never continue it (abstraction-download DL-O2).
func TestListKindUnitsKeepsItsBudget(t *testing.T) {
	p, _ := openUnitProvider(t)
	c := acceptanceAs(p, "alice")
	for i := range 300 {
		s := submission(p, fmt.Sprintf("other-%03d", i))
		s.Kind = "note"
		accept(t, c, s)
	}
	kept := accept(t, c, submission(p, "the-download")).OperationID
	view := &KindView{bound: &bound{provider: p, scope: "operator"}, permit: granting(accessAllowed), decided: true, contract: "example.test/operator@1"}
	row := func(u KindUnit) (string, bool) {
		if u.Nodes[0].Record.Kind != "download" {
			return "", false
		}
		return u.Unit.Head, true
	}
	var found []string
	pages, empty := 0, 0
	cursor := ""
	for {
		page := ListKindUnits(view, cursor, 64, row)
		if page.Outcome != api.InventoryOutcomePage {
			t.Fatalf("page %d: %+v", pages, page)
		}
		pages++
		if len(page.Rows) == 0 && !page.Complete {
			empty++
		}
		found = append(found, page.Rows...)
		if page.Complete {
			break
		}
		if page.Next == "" || pages > 16 {
			t.Fatalf("page %d did not advance: %+v", pages, page)
		}
		// A lost reply to a continuation replays the same page; an empty
		// cursor starts a new listing.
		if again := ListKindUnits(view, cursor, 64, row); cursor != "" && fmt.Sprint(again) != fmt.Sprint(page) {
			t.Fatalf("replay %+v differs from %+v", again, page)
		}
		cursor = page.Next
	}
	if len(found) != 1 || found[0] != kept {
		t.Fatalf("kept rows %v, want [%s]", found, kept)
	}
	if pages < 2 || empty < 1 {
		t.Fatalf("%d pages, %d empty: 301 records fit no single 256-record page", pages, empty)
	}
	// The job's own listing of units and the kind's never continue each other.
	operator := operatorAs(p, granting(accessAllowed))
	units, err := operator.ListAccountUnits("", 1)
	if err != nil || units.Next == "" {
		t.Fatalf("ListAccountUnits: %+v %v", units, err)
	}
	if page := ListKindUnits(view, units.Next, 1, row); page.Outcome != api.InventoryOutcomeGap {
		t.Fatalf("a units cursor continued the kind's listing: %+v", page)
	}
	first := ListKindUnits(view, "", 1, row)
	if first.Next == "" {
		t.Fatalf("the kind's first page: %+v", first)
	}
	if page, err := operator.ListAccountUnits(first.Next, 1); err != nil || page.Outcome != api.InventoryOutcomeGap {
		t.Fatalf("the kind's cursor continued ListAccountUnits: %+v %v", page, err)
	}
	// A caller without a scope reads nothing.
	if page := ListKindUnits(&KindView{bound: &bound{provider: p}, permit: granting(accessAllowed), decided: true, contract: view.contract}, "", 1, row); page.Outcome != api.InventoryOutcomeForbidden {
		t.Fatalf("a scopeless caller: %+v", page)
	}
}

// Without a configured decision every kind operator call is forbidden, and
// the decision is asked for each call with the kind's contract.
func TestKindViewDecidesEveryCall(t *testing.T) {
	asked := []string{}
	permit := func(service, method, _ string) access {
		asked = append(asked, service+"#"+method)
		return accessUnavailable
	}
	if (&KindView{permit: permit, decided: false, contract: "x/operator@1"}).Decide("List") != KindForbidden || len(asked) != 0 {
		t.Fatal("an undecided view allowed or asked")
	}
	v := &KindView{permit: permit, decided: true, contract: "x/operator@1"}
	if v.Decide("List") != KindUnavailable || v.Decide("Raise") != KindUnavailable || fmt.Sprint(asked) != "[x/operator@1#List x/operator@1#Raise]" {
		t.Fatalf("decisions asked %v", asked)
	}
}
