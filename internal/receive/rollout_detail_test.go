package receive

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// A long reason leaves room for the action taken, which always survives.
func TestRolloutDetailKeepsTheActionAfterALongReason(t *testing.T) {
	long := strings.Repeat("é", 3000)
	got := rolloutDetail(long, "halted")
	if !strings.HasSuffix(got, "; onFailure: halted") || len(got) > object.MaxStatusDetail || !utf8.ValidString(got) {
		t.Fatalf("%d bytes, ends %q", len(got), got[max(0, len(got)-30):])
	}
	if got := rolloutDetail("", "halted"); got != "onFailure: halted" {
		t.Fatalf("%q", got)
	}
	if got := rolloutDetail("short", ""); got != "short" {
		t.Fatalf("%q", got)
	}
	if got := rolloutDetail("short", "halted"); got != "short; onFailure: halted" {
		t.Fatalf("%q", got)
	}
}
