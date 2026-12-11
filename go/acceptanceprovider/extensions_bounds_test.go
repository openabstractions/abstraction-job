package acceptanceprovider

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// The JOB-A20 bounds: more than 8 extensions, a name over 128 bytes and a
// value over 1 KiB. A caller of the provider gets invalid for each from
// SubmitWithExtensions and from SubmitSet, and the provider journals nothing.
// On the wire the decoder refuses the first two as bad_value before the
// method runs, because the IDL declares them; the value bound, which the IDL
// cannot declare, reaches the provider as invalid [JOB-A20].
func TestSubmissionExtensionBoundsJournalNothing(t *testing.T) {
	nine := map[string]api.Raw{}
	for i := range 9 {
		nine[fmt.Sprintf("example.test/e%d@1", i)] = `1`
	}
	cases := []struct {
		name       string
		extensions map[string]api.Raw
		wire       string
	}{
		{"nine keys", nine, "bad_value"},
		{"a 129-byte name", map[string]api.Raw{strings.Repeat("n", 129): `1`}, "bad_value"},
		{"a 1025-byte value", map[string]api.Raw{"example.test/class@1": api.Raw(`"` + strings.Repeat("v", 1023) + `"`)}, ""},
	}
	root := t.TempDir()
	p, err := OpenWithExecutor(root, "logical-owner", declaringExecutor{testExecutor{profile: "test-v1", prefix: "private/"}})
	if err != nil {
		t.Fatal(err)
	}
	c := p.Bind("alice")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := submission(p, "bounded")
			v, err := c.SubmitWithExtensions(api.SubmissionWithExtensions{Submission: s, Extensions: tc.extensions})
			if err != nil || v.Outcome.String() != "invalid" || v.Receipt != nil {
				t.Fatalf("SubmitWithExtensions: %+v %v", v, err)
			}
			if set, err := c.SubmitSet(api.JobSet{Members: []api.SetMember{{Submission: s, Extensions: tc.extensions}}}); err != nil || set.Outcome.String() != "invalid" || len(set.Receipts) != 0 {
				t.Fatalf("SubmitSet: %+v %v", set, err)
			}
			if files := journalFiles(t, p); len(files) != 0 {
				t.Fatalf("journaled %d records", len(files))
			}
			frame := wireSubmission(t, s, tc.extensions)
			_, err = api.DecodeSubmissionWithExtensions(frame)
			var refusal *api.Refusal
			switch {
			case tc.wire == "" && err != nil:
				t.Fatalf("the decoder refused a bound only Submit can check: %v", err)
			case tc.wire != "" && (!errors.As(err, &refusal) || refusal.Word != tc.wire):
				t.Fatalf("decoder: %v, want %s", err, tc.wire)
			}
		})
	}
	// Nothing was sealed: the same identity within the bounds is accepted.
	s := submission(p, "bounded")
	v, err := c.SubmitWithExtensions(api.SubmissionWithExtensions{Submission: s, Extensions: map[string]api.Raw{"example.test/class@1": api.Raw(`"` + strings.Repeat("v", 1022) + `"`)}})
	if err != nil || v.Outcome.String() != "accepted" {
		t.Fatalf("in bounds: %+v %v", v, err)
	}
}

// wireSubmission is a SubmitWithExtensions request as a sender that skipped
// the generated writer's checks would frame it: a valid frame with its
// extensions written in by hand.
func wireSubmission(t *testing.T, s api.Submission, extensions map[string]api.Raw) []byte {
	t.Helper()
	frame := strings.TrimRight(string(api.EncodeSubmissionWithExtensions(&api.SubmissionWithExtensions{Submission: s})), "\n")
	var b strings.Builder
	b.WriteString(`,"extensions":{`)
	first := true
	for name, value := range extensions {
		if !first {
			b.WriteString(",")
		}
		first = false
		fmt.Fprintf(&b, "%q:%s", name, value)
	}
	b.WriteString("}}")
	return []byte(strings.TrimSuffix(frame, "}") + b.String())
}
