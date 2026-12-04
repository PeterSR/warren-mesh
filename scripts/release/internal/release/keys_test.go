package release

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

const (
	k1 = "RWQZkdp5r3VEwu5MSlkYzk3CQUjXI/KTqBguKLNYjTqw8WaPkFDDS9HE"
	k2 = "ed25519:7kxKWRjOTcJBSNcj8pOoGC4os1iNOrDxZo-QUMNL0cQ"
	// What `warren preset keys` prints for k1 (k2 is the same key in its
	// other form).
	k1fp = k2
	// A different key.
	k3 = "ed25519:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

func vars(t *testing.T, indexes, a, b string) string {
	t.Helper()
	out, err := json.Marshal(map[string]string{
		"WARREN_RELEASE_TRUSTED_INDEXES": indexes,
		"WARREN_RELEASE_PUBLIC_KEY_1":    a,
		"WARREN_RELEASE_PUBLIC_KEY_2":    b,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func str(s string) *string { return &s }

func TestTrustedKeysAccepted(t *testing.T) {
	tests := []struct {
		name    string
		indexes string
		signing *string
		want    string
	}{
		{"two keys", "1,2", nil, k1 + "," + k2},
		{"signing key trusted", "1,2", str("2"), k1 + "," + k2},
		{"first is the signing key", "1,2", str("1"), k1 + "," + k2},
		{"one key", "2", nil, k2},
		{"order follows the indexes", "2,1", nil, k2 + "," + k1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keys, err := TrustedKeys(vars(t, tt.indexes, k1, k2), tt.signing)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(keys, ","); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestTrustedKeysRefused(t *testing.T) {
	const nl, cr = "\n", "\r"
	tests := []struct {
		name    string
		indexes string
		a, b    string
		signing *string
	}{
		{"newline injection in a key", "1", k1 + nl + "NODE_OPTIONS=--require=/tmp/x.js", k2, nil},
		{"carriage return in a key", "1", k1 + cr, k2, nil},
		{"space in a key", "1", k1 + " x", k2, nil},
		{"leading space in a key", "1", " " + k1, k2, nil},
		{"key line twice", "1", k1 + nl + k1, k2, nil},
		{"newline injection in the indexes", "1" + nl + "2", k1, k2, nil},
		{"env line in the indexes", "1" + nl + "PATH=/tmp", k1, k2, nil},
		{"carriage return in the indexes", "1" + cr, k1, k2, nil},
		{"space in the indexes", "1, 2", k1, k2, nil},
		{"index listed twice", "1,1", k1, k2, nil},
		{"index listed twice, later", "1,2,1", k1, k2, nil},
		{"missing key", "1,3", k1, k2, nil},
		{"not a key", "1", "RW-not-a-key", k2, nil},
		{"empty key", "1", "", k2, nil},
		{"empty indexes", "", k1, k2, nil},
		{"signing key not trusted", "1", k1, k2, str("2")},
		{"empty signing index", "1,2", k1, k2, str("")},
		{"newline in the signing index", "1,2", k1, k2, str("1" + nl + "2")},
		{"signing index zero", "1,2", k1, k2, str("0")},
		{"signing index with a leading zero", "1,2", k1, k2, str("01")},
		{"signing index of five digits", "1,2", k1, k2, str("10000")},
		{"signing index with a sign", "1,2", k1, k2, str("+1")},
		{"signing index with a space", "1,2", k1, k2, str("1 ")},
		{"trailing newline in the indexes", "1" + nl, k1, k2, nil},
		{"trailing newline in a key", "1", k1 + nl, k2, nil},
		{"two trailing newlines after a key", "1", k1 + nl + nl, k2, nil},
		{"trailing newline in the signing index", "1,2", k1, k2, str("1" + nl)},
		{"trailing comma in the indexes", "1,", k1, k2, nil},
		{"leading comma in the indexes", ",1", k1, k2, nil},
		{"index with a leading zero", "01", k1, k2, nil},
		{"index zero", "0", k1, k2, nil},
		{"index of five digits", "10000", k1, k2, nil},
		{"minisign key too short", "1", k1[:55], k2, nil},
		{"minisign key too long", "1", k1 + "A", k2, nil},
		{"minisign key with a bad character", "1", k1[:20] + "!" + k1[21:], k2, nil},
		{"ed25519 key too short", "2", k1, k2[:len(k2)-1], nil},
		{"ed25519 key too long", "2", k1, k2 + "A", nil},
		{"ed25519 prefix in upper case", "2", k1, "ED25519:" + k2[len("ed25519:"):], nil},
		{"ed25519 key with a padding", "2", k1, k2[:len(k2)-1] + "=", nil},
		{"a unicode look-alike", "1", k1[:10] + "а" + k1[11:], k2, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keys, err := TrustedKeys(vars(t, tt.indexes, tt.a, tt.b), tt.signing)
			if err == nil {
				t.Fatalf("accepted: %q", keys)
			}
		})
	}
}

// NUL cannot be written in a Go string literal in a JSON text by accident; the
// JSON escape is how it arrives.
func TestTrustedKeysRefusedRawJSON(t *testing.T) {
	tests := []struct{ name, json string }{
		{"NUL in the indexes", `{"WARREN_RELEASE_TRUSTED_INDEXES":"1\u0000","WARREN_RELEASE_PUBLIC_KEY_1":"` + k1 + `"}`},
		{"NUL inside a key", `{"WARREN_RELEASE_TRUSTED_INDEXES":"1","WARREN_RELEASE_PUBLIC_KEY_1":"RWQZ\u0000kdp5r3VEwu5MSlkYzk3CQUjXI/KTqBguKLNYjTqw8WaPkFDDS9HE"}`},
		{"NUL after a key", `{"WARREN_RELEASE_TRUSTED_INDEXES":"1","WARREN_RELEASE_PUBLIC_KEY_1":"` + k1 + `\u0000"}`},
		{"a number for the indexes", `{"WARREN_RELEASE_TRUSTED_INDEXES":1}`},
		{"a number for a key", `{"WARREN_RELEASE_TRUSTED_INDEXES":"1","WARREN_RELEASE_PUBLIC_KEY_1":1}`},
		{"an array for a key", `{"WARREN_RELEASE_TRUSTED_INDEXES":"1","WARREN_RELEASE_PUBLIC_KEY_1":["` + k1 + `"]}`},
		{"null indexes", `{"WARREN_RELEASE_TRUSTED_INDEXES":null}`},
		{"no variables", `{}`},
		{"not an object", `["1"]`},
		{"not JSON", `WARREN_RELEASE_TRUSTED_INDEXES=1`},
		{"empty", ``},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if keys, err := TrustedKeys(tt.json, nil); err == nil {
				t.Fatalf("accepted: %q", keys)
			}
		})
	}
}

func TestFingerprint(t *testing.T) {
	for _, tt := range []struct{ key, want string }{
		{k1, k1fp},
		{k2, k2},
		{k3, k3},
	} {
		got, err := Fingerprint(tt.key)
		if err != nil || got != tt.want {
			t.Errorf("Fingerprint(%q) = %q, %v; want %q", tt.key, got, err, tt.want)
		}
	}
}

// TestMain lets the test binary stand in for a warren binary: when
// FAKE_WARREN_KEYS is set it prints that text for `preset keys` and exits.
func TestMain(m *testing.M) {
	if out, ok := os.LookupEnv("FAKE_WARREN_KEYS"); ok {
		if len(os.Args) == 3 && os.Args[1] == "preset" && os.Args[2] == "keys" {
			os.Stdout.WriteString(out)
			os.Exit(0)
		}
		os.Exit(3)
	}
	os.Exit(m.Run())
}

func TestCheckWarren(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{k1, k3}
	tests := []struct {
		name, printed string
		ok            bool
	}{
		{"exactly the keys", k1fp + "\n" + k3 + "\n", true},
		{"in another order", k3 + "\n" + k1fp + "\n", true},
		{"one missing", k1fp + "\n", false},
		{"one extra", k1fp + "\n" + k3 + "\n" + k3 + "\n", false},
		{"another key", k1fp + "\n" + k2[:len(k2)-1] + "A\n", false},
		{"none", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("FAKE_WARREN_KEYS", tt.printed)
			err := CheckWarren(self, keys)
			if (err == nil) != tt.ok {
				t.Fatalf("err = %v, want ok = %v", err, tt.ok)
			}
			if err != nil && !strings.Contains(err.Error(), "differ from the trusted keys") {
				t.Fatalf("unexpected message: %v", err)
			}
		})
	}
	t.Run("a binary that fails", func(t *testing.T) {
		if err := CheckWarren(self+"-missing", keys); err == nil {
			t.Fatal("accepted a missing binary")
		}
	})
}
