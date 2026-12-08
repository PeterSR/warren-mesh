package main

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// Told to stop while it waits for a busy port, the plugin exits 0 without
// an error: a stop is not a failure.
func TestStopDuringBusyPortWaitExitsZero(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	if code := run(ctx, []string{"--listen", busy.Addr().String(), "--name", "a", "--dir", t.TempDir()}, io.Discard); code != 0 {
		t.Fatalf("exit %d", code)
	}
}
