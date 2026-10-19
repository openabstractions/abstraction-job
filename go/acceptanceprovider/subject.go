package acceptanceprovider

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"unicode/utf8"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/remote"
)

// AuthenticatedSubject is receiver-bound identity retained for an accepted job.
// Executable is the observed path used by local JOB-A1 scoping. Program is the
// receiving service's rights subject, which may be an MSIX package family.
type AuthenticatedSubject struct {
	AccountKind string
	Account     string
	Executable  string
	Program     string
}

// Binding is supplied by a receiving boundary, never decoded from a request.
// Origin is "local" for a native peer or "remote" for a receiver-owned mapping.
// Peer is the native peer a local binding was derived from, for the
// executor's decisions about new work. It is never journaled, and a binding
// rebuilt from a journal has none.
type Binding struct {
	Scope    string
	Subject  *AuthenticatedSubject
	Origin   string
	Evidence string
	Peer     *identity.Peer
}

func (b Binding) valid() error {
	if b.Scope == "" || len(b.Scope) > MaxCallerScopeBytes || !utf8.ValidString(b.Scope) {
		return errors.New("acceptance: invalid binding scope")
	}
	if b.Peer != nil && b.Origin != "local" {
		return errors.New("acceptance: only a local binding carries a peer")
	}
	if b.Subject == nil {
		if b.Origin != "" || b.Evidence != "" {
			return errors.New("acceptance: binding subject required")
		}
		return nil
	}
	s := b.Subject
	if (s.AccountKind != "windows" && s.AccountKind != "posix") || s.Account == "" || s.Program == "" || !utf8.ValidString(s.Account) || !utf8.ValidString(s.Program) || len(s.Account) > 1024 || len(s.Program) > 4096 || b.Origin != "local" && b.Origin != "remote" {
		return errors.New("acceptance: invalid binding subject")
	}
	if b.Origin == "local" {
		if strings.HasPrefix(s.Program, remote.SubjectPrefix) {
			return errors.New("acceptance: remote subject is not a local program")
		}
		if b.Evidence != "" {
			return errors.New("acceptance: local binding has remote evidence")
		}
		// A boxed caller's observation is its box, the same as its program
		// (identity ID-O1); every other caller's is its clean image path.
		if boxed := identity.ValidOneBoxSubject(s.Executable) || identity.ValidOneBoxSubject(s.Program); boxed && s.Executable != s.Program ||
			!boxed && (s.Executable == "" || !filepath.IsAbs(s.Executable) || filepath.Clean(s.Executable) != s.Executable) {
			return errors.New("acceptance: invalid local executable")
		}
		scope, err := LocalSubjectScope(s.AccountKind, s.Account, s.Executable)
		if err != nil || scope != b.Scope {
			return errors.New("acceptance: local subject scope mismatch")
		}
	} else {
		if s.Executable != "" {
			return errors.New("acceptance: remote executable is not receiver proof")
		}
		key, err := remote.ParseSubjectProgram(s.Program)
		if err != nil || b.Evidence != hex.EncodeToString(key[:]) {
			return errors.New("acceptance: remote certificate key evidence required")
		}
		var nonzero bool
		for _, b := range key {
			nonzero = nonzero || b != 0
		}
		if !nonzero {
			return errors.New("acceptance: remote certificate key evidence required")
		}
		scope, err := RemoteSubjectScope(s.AccountKind, s.Account, s.Program)
		if err != nil || scope != b.Scope {
			return errors.New("acceptance: remote subject scope mismatch")
		}
	}
	return nil
}

// LocalSubjectScope names one observed account and executable across restarts.
// The executable of a caller inside an OA box is its box subject
// (identity.ScopeProgram), whose scope no image path shares.
func LocalSubjectScope(kind, account, executable string) (string, error) {
	if (kind == "windows" || kind == "posix") && account != "" && identity.ValidOneBoxSubject(executable) {
		return subjectScope(kind, account, executable)
	}
	if (kind != "windows" && kind != "posix") || account == "" || executable == "" || !filepath.IsAbs(executable) {
		return "", errors.New("acceptance: proven account and absolute executable required")
	}
	return subjectScope(kind, account, filepath.Clean(executable))
}

// RemoteSubjectScope names the receiving account and canonical remote program.
// It is job ownership, not a substitute for the account/program Rights subject.
func RemoteSubjectScope(kind, account, program string) (string, error) {
	if (kind != "windows" && kind != "posix") || account == "" || !utf8.ValidString(account) || len(account) > 1024 || !remote.ValidSubjectProgram(program) {
		return "", errors.New("acceptance: receiving account and canonical remote program required")
	}
	return subjectScope(kind, account, program)
}

func subjectScope(kind, account, program string) (string, error) {
	data, err := json.Marshal([]string{"owner-program@1", kind, account, program})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(data)
	return "owner-program@1:" + hex.EncodeToString(digest[:]), nil
}
