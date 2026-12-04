package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"a"}, {"a", "b", "c", "d"}, {"a", "b", "c", "d", "e", "f"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 || out.Len() != 0 || !strings.Contains(errOut.String(), "usage: go run ./scripts/release/sign") {
			t.Errorf("%v: got %d %q %q", args, code, out.String(), errOut.String())
		}
	}
}

func TestBadVersion(t *testing.T) {
	for _, v := range []string{"v1.0.0", "1.0", "", "1.0.0 "} {
		var out, errOut bytes.Buffer
		dir := t.TempDir()
		if code := run([]string{"warren", dir, v, "key", dir + "/out"}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "is not a release version") {
			t.Errorf("%q: got %d %q", v, code, errOut.String())
		}
	}
}
