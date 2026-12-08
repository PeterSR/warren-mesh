package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestVersionAndMissingDir(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"-version"}, &out, &errb); code != 0 || strings.TrimSpace(out.String()) == "" {
		t.Errorf("-version: %d %q", code, out.String())
	}
	t.Setenv("WARREN_PROGRAM_DIR", "")
	if code := run(context.Background(), nil, &out, &errb); code != 2 || !strings.Contains(errb.String(), "no program directory") {
		t.Errorf("no dir: %d %q", code, errb.String())
	}
	if code := run(context.Background(), []string{"-nope"}, &out, &errb); code != 2 {
		t.Errorf("bad flag: %d", code)
	}
}
