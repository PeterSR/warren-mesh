package main

import (
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrefixLines(t *testing.T) {
	for _, tt := range []struct{ in, want string }{
		{"a\nb\n", "> a\n> b\n"},
		{"a", "> a\n"},
		{"", ""},
		{"a\n\nb\n", "> a\n> \n> b\n"},
	} {
		if got := prefixLines("> ", tt.in); got != tt.want {
			t.Errorf("prefixLines(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestFirstLines(t *testing.T) {
	in := "1\n2\n3\n4\n"
	for n, want := range map[int]string{0: "", 2: "1\n2\n", 4: "1\n2\n3\n4\n", 20: "1\n2\n3\n4\n"} {
		if got := firstLines(in, n); got != want {
			t.Errorf("firstLines(%d) = %q, want %q", n, got, want)
		}
	}
	if got := firstLines("no newline", 5); got != "no newline" {
		t.Errorf("got %q", got)
	}
}

func TestProgramYAML(t *testing.T) {
	y := programYAML("3601")
	for _, want := range []string{"kind: Program", "name: hello", "path: /usr/bin/sleep", `args: ["3601"]`} {
		if !strings.Contains(y, want) {
			t.Errorf("%q missing from\n%s", want, y)
		}
	}
}

func TestPlatform(t *testing.T) {
	if got := platform(); got != "linux-"+runtime.GOARCH {
		t.Fatalf("got %q", got)
	}
}

func TestWaitforPollsUntilTrue(t *testing.T) {
	s := &smoke{poll: time.Millisecond}
	var calls atomic.Int32
	s.waitfor("three calls", 5, func() bool { return calls.Add(1) == 3 })
	if calls.Load() != 3 {
		t.Fatalf("called %d times", calls.Load())
	}
}

func TestPidOfFindsNothing(t *testing.T) {
	s := &smoke{uid: 0}
	if pid := s.pidOf("no-such-duration-424242"); pid != "" {
		t.Fatalf("found pid %q", pid)
	}
	if !s.gone("no-such-duration-424242")() || s.running("no-such-duration-424242")() {
		t.Fatal("running and gone disagree")
	}
}
