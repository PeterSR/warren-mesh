package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"
)

type hostileNet struct{ reason string }

func (n hostileNet) Probe(context.Context, string) (string, error) {
	return "", &bootstrap.TargetError{Reason: n.reason}
}
func (hostileNet) Run(context.Context, bootstrap.Run, string, io.Reader, io.Writer) error {
	return nil
}

// A link's bad-target reason (and the target the user typed) reach
// the terminal through die/fatalText. No ESC, C1, bidi or other control
// character may survive, and the reason may not start a new line.
func TestBadTargetReasonStaysOnOneCleanLine(t *testing.T) {
	evil := "\x1b]52;c;cHduZWQ=\a\x1b[2J\u009b31m\u202egnp.exe\u2066\r\nfake: ok\x00"
	srv := httptest.NewServer(bootstrap.Handler(hostileNet{evil}))
	defer srv.Close()
	client := srv.Client()
	client.Transport = rewriteHost{srv.URL}
	_, err := bootstrap.ProbeTarget(context.Background(), client, "a@b\x1b[31m")
	if err == nil {
		t.Fatal("no error")
	}
	out := fatalText(err)
	t.Logf("shown: %q", out)
	for _, r := range out {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) || (r >= 0x2066 && r <= 0x2069) || (r >= 0x202a && r <= 0x202e) {
			t.Errorf("%U survived", r)
		}
	}
	if strings.Contains(out, "\n") {
		t.Errorf("the reason forged a line: %q", out)
	}
	if !strings.Contains(out, "refused") {
		t.Errorf("unexpected text %q", out)
	}
}

type rewriteHost struct{ base string }

func (r rewriteHost) RoundTrip(req *http.Request) (*http.Response, error) {
	u := r.base + req.URL.Path
	nr, _ := http.NewRequestWithContext(req.Context(), req.Method, u, req.Body)
	nr.Header = req.Header
	return http.DefaultTransport.RoundTrip(nr)
}
