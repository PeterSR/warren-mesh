package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

const (
	k1 = "RWQZkdp5r3VEwu5MSlkYzk3CQUjXI/KTqBguKLNYjTqw8WaPkFDDS9HE"
	k2 = "ed25519:7kxKWRjOTcJBSNcj8pOoGC4os1iNOrDxZo-QUMNL0cQ"
	k3 = "ed25519:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

// TestMain lets the test binary stand in for warren in the --check tests.
func TestMain(m *testing.M) {
	if out, ok := os.LookupEnv("FAKE_WARREN_KEYS"); ok {
		os.Stdout.WriteString(out)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func varsJSON(t *testing.T, indexes string) string {
	t.Helper()
	b, err := json.Marshal(map[string]string{
		"WARREN_RELEASE_TRUSTED_INDEXES": indexes,
		"WARREN_RELEASE_PUBLIC_KEY_1":    k1,
		"WARREN_RELEASE_PUBLIC_KEY_2":    k3,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func do(vars string, args ...string) (code int, out, errOut string) {
	var o, e bytes.Buffer
	getenv := func(k string) string {
		if k == "VARS_JSON" {
			return vars
		}
		return ""
	}
	code = run(args, getenv, &o, &e)
	return code, o.String(), e.String()
}

func TestKeysOutput(t *testing.T) {
	code, out, errOut := do(varsJSON(t, "1,2"))
	if code != 0 || out != k1+","+k3+"\n" || errOut != "" {
		t.Fatalf("got %d %q %q", code, out, errOut)
	}
	code, out, _ = do(varsJSON(t, "1,2"), "--signing-index", "2")
	if code != 0 || out != k1+","+k3+"\n" {
		t.Fatalf("got %d %q", code, out)
	}
}

func TestKeysRefusals(t *testing.T) {
	tests := []struct {
		name string
		vars string
		args []string
		code int
		msg  string
	}{
		{"signing key not trusted", varsJSON(t, "1"), []string{"--signing-index", "2"}, 1, "not among the trusted keys"},
		{"signing index missing its value", varsJSON(t, "1"), []string{"--signing-index"}, 1, "--signing-index needs a value"},
		{"check missing its value", varsJSON(t, "1"), []string{"--check"}, 1, "--check needs a warren binary"},
		{"unknown flag", varsJSON(t, "1"), []string{"--nope"}, 2, "usage"},
		{"positional argument", varsJSON(t, "1"), []string{"x"}, 2, "usage"},
		{"no VARS_JSON", "", nil, 1, "VARS_JSON must hold"},
		{"empty signing index", varsJSON(t, "1,2"), []string{"--signing-index", ""}, 1, "must be a key number"},
		{"bad indexes", varsJSON(t, "1,"), nil, 1, "must be key numbers"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, out, errOut := do(tt.vars, tt.args...)
			if code != tt.code || out != "" || !strings.Contains(errOut, tt.msg) {
				t.Fatalf("got %d %q %q; want %d and %q", code, out, errOut, tt.code, tt.msg)
			}
		})
	}
}

func TestKeysCheck(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKE_WARREN_KEYS", k2+"\n"+k3+"\n")
	code, out, errOut := do(varsJSON(t, "1,2"), "--check", self)
	if code != 0 || out != "" || errOut != "" {
		t.Fatalf("matching keys: got %d %q %q", code, out, errOut)
	}
	code, out, errOut = do(varsJSON(t, "1"), "--check", self)
	if code != 1 || out != "" || !strings.Contains(errOut, "differ from the trusted keys") || !strings.Contains(errOut, "warren trusts:") {
		t.Fatalf("different keys: got %d %q %q", code, out, errOut)
	}
}
