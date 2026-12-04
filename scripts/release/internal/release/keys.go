// Package release holds the logic of the release scripts under scripts/release
// that more than one program uses: reading the trusted release keys from the
// repository variables, and building and verifying the signed presets and
// bundles.
package release

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"slices"
	"strings"
)

// Every value is checked as a whole string against a strict pattern before it
// is used, since the result is written to $GITHUB_ENV and passed to the
// linker: a value with a newline, a carriage return, a space, a NUL or any
// other character outside the set is refused. In Go's regexp, ^ and $ without
// the multi-line flag match only at the very start and end of the text, so a
// trailing newline does not slip through.
var (
	indexesRe = regexp.MustCompile(`^[1-9][0-9]{0,3}(,[1-9][0-9]{0,3})*$`)
	indexRe   = regexp.MustCompile(`^[1-9][0-9]{0,3}$`)
	// A minisign public key line (base64 of 42 bytes, 56 characters) or an
	// ed25519:<base64url> key (43 characters after the prefix).
	keyRe = regexp.MustCompile(`^(RW[A-Za-z0-9+/]{54}|ed25519:[A-Za-z0-9_-]{43})$`)
)

// stringVar returns the variable's value, or "" when it is missing or not a
// JSON string.
func stringVar(vars map[string]any, name string) string {
	s, _ := vars[name].(string)
	return s
}

// ValidIndex reports whether s is a key number such as 1 or 12.
func ValidIndex(s string) bool { return indexRe.MatchString(s) }

// TrustedKeys reads the repository variables (a JSON object, what the
// workflow passes as toJSON(vars)) and returns the public keys the release
// trusts, in the order WARREN_RELEASE_TRUSTED_INDEXES lists them.
// WARREN_RELEASE_TRUSTED_INDEXES lists key numbers, such as "1,2"; each
// selects WARREN_RELEASE_PUBLIC_KEY_<n>. When signing is not nil, that number
// must be among the trusted ones: a release must trust the key that signs it.
func TrustedKeys(varsJSON string, signing *string) ([]string, error) {
	var vars map[string]any
	if err := json.Unmarshal([]byte(varsJSON), &vars); err != nil {
		return nil, fmt.Errorf("VARS_JSON is not a JSON object: %w", err)
	}
	indexes := stringVar(vars, "WARREN_RELEASE_TRUSTED_INDEXES")
	if !indexesRe.MatchString(indexes) {
		return nil, errors.New("WARREN_RELEASE_TRUSTED_INDEXES must be key numbers separated by commas, such as 1,2")
	}
	list := strings.Split(indexes, ",")
	if signing != nil {
		if !indexRe.MatchString(*signing) {
			return nil, errors.New("WARREN_RELEASE_SIGNING_INDEX must be a key number")
		}
		if !slices.Contains(list, *signing) {
			return nil, fmt.Errorf("the signing key %s is not among the trusted keys %s", *signing, indexes)
		}
	}
	var keys []string
	seen := map[string]bool{}
	for _, n := range list {
		if seen[n] {
			return nil, fmt.Errorf("key number %s is listed twice", n)
		}
		seen[n] = true
		key := stringVar(vars, "WARREN_RELEASE_PUBLIC_KEY_"+n)
		if !keyRe.MatchString(key) {
			return nil, fmt.Errorf("WARREN_RELEASE_PUBLIC_KEY_%s is missing or not a public key", n)
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// Fingerprint returns the ed25519:<base64url> form `warren preset keys`
// prints for a public key: a key in that form as it is, a minisign key line as
// the last 32 of its 42 bytes.
func Fingerprint(key string) (string, error) {
	if strings.HasPrefix(key, "ed25519:") {
		return key, nil
	}
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		return "", err
	}
	if len(raw) < 32 {
		return "", fmt.Errorf("public key of %d bytes", len(raw))
	}
	return "ed25519:" + base64.RawURLEncoding.EncodeToString(raw[len(raw)-32:]), nil
}

// CheckWarren checks that the warren binary trusts exactly the given keys
// (`warren preset keys`), whatever the order.
func CheckWarren(warren string, keys []string) error {
	var want []string
	for _, k := range keys {
		f, err := Fingerprint(k)
		if err != nil {
			return err
		}
		want = append(want, f)
	}
	var stdout bytes.Buffer
	cmd := exec.Command(warren, "preset", "keys")
	cmd.Stdout = &stdout
	_ = cmd.Run() // a failure shows as a difference below
	got := lines(stdout.String())
	slices.Sort(want)
	if !slices.Equal(got, want) {
		return fmt.Errorf("warren trusts:\n%s\nthe release trusts:\n%s\nthe release keys built into %s differ from the trusted keys",
			strings.Join(got, "\n"), strings.Join(want, "\n"), warren)
	}
	return nil
}

// lines returns the sorted non-empty lines of s.
func lines(s string) []string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if l != "" {
			out = append(out, l)
		}
	}
	slices.Sort(out)
	return out
}
