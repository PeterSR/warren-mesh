package main

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"testing/iotest"
)

func TestParseDialAddress(t *testing.T) {
	const key = "ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM"
	for arg, want := range map[string][2]string{
		"echo@laptop":            {"echo", "laptop"},
		"warren:echo@laptop":     {"echo", "laptop"},
		"warren://echo@laptop":   {"echo", "laptop"},
		"warren:echo@box.laptop": {"echo", "box.laptop"},
		"echo@" + key:            {"echo", key},
		"warren:echo@" + key:     {"echo", key},
		"warren-exec@laptop":     {"warren-exec", "laptop"},
	} {
		service, node, err := parseDialAddress(arg)
		if err != nil || service != want[0] || node != want[1] {
			t.Errorf("%q: %q %q %v, want %q", arg, service, node, err, want)
		}
	}
	for arg, why := range map[string]string{
		"echo":               `missing "@"`,
		"@laptop":            "empty service",
		"//echo@laptop":      "only for warren://",
		"WARREN:echo@laptop": "lower case",
		"warren:warren:e@l":  "bad service",
		"*@laptop":           "wildcard",
		"echo@../../control": "bad child node",
		"echo@laptop/x":      "bad node",
		"../echo@laptop":     "bad service",
		"echo@laptop[tcp]":   "[link]",
	} {
		_, _, err := parseDialAddress(arg)
		if err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%q: %v, want an error with %q", arg, err, why)
			continue
		}
		if !strings.Contains(err.Error(), `"`+arg+`"`) {
			t.Errorf("%q: the error does not quote what was written: %v", arg, err)
		}
	}
}

// Input that fails part way ends the stream and is the error, even when the
// service would wait for more for ever.
func TestPipeStreamInputFails(t *testing.T) {
	here, there := net.Pipe()
	defer there.Close()
	go func() { _, _ = io.Copy(io.Discard, there) }() // testwait:ok ends when the pipe closes
	broken := errors.New("disk gone")
	if err := pipeStream(here, io.MultiReader(strings.NewReader("x"), iotest.ErrReader(broken)), io.Discard); !errors.Is(err, broken) {
		t.Fatalf("got %v, want %v", err, broken)
	}
}
