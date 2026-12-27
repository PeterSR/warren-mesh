package selector

import (
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

const urlTestKey = "ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM"

func TestParseURL(t *testing.T) {
	for _, c := range []struct{ address, service, node string }{
		{"browser@laptop", "browser", "laptop"},
		{"browser@researcher.server", "browser", "researcher.server"},
		{"browser@" + urlTestKey, "browser", urlTestKey},
	} {
		bare := "warren:" + c.address
		for _, url := range []string{bare, "warren://" + c.address} {
			a, err := ParseURL(url)
			if err != nil || a != (Address{Service: c.service, Node: c.node}) {
				t.Errorf("ParseURL(%q) = %+v, %v", url, a, err)
				continue
			}
			if got, err := a.URL(); err != nil || got != bare {
				t.Errorf("URL() of %q = %q, %v, want %q", url, got, err, bare)
			}
		}
	}
}

// The literal here (no exported constant takes its value from lib) must stay
// the one the URL check uses.
func TestMaxChildNameMatchesGrammar(t *testing.T) {
	if MaxChildName != grammar.MaxChildName {
		t.Errorf("MaxChildName = %d, grammar has %d", MaxChildName, grammar.MaxChildName)
	}
}

func TestParseURLRefuses(t *testing.T) {
	long := strings.Repeat("a", MaxChildName+1)
	for _, c := range []struct{ url, names string }{
		{"browser@laptop", `missing the "warren:" prefix`},
		{"WARREN:browser@laptop", "lower case"},
		// One "//" is dropped, and only that.
		{"warren:///browser@laptop", `bad service "/browser"`},
		{"warren://browser@laptop/", `bad node "laptop/"`},
		{"warren://browser@laptop/path", `bad node "laptop/path"`},
		{"warren://browser@laptop:80", `bad node "laptop:80"`},
		{"WARREN://browser@laptop", "lower case"},
		{"warren://", `missing "@"`},
		{"warren://browser@laptop[tcp]", "brackets have no effect"},
		{"warren:browser", `missing "@"`},
		{"warren:*@laptop", "wildcard"},
		{"warren:browser@*", "wildcard"},
		{"warren:-@researcher.server", "child caller"},
		{"warren:browser@laptop[tcp]", "brackets have no effect"},
		{"warren:browser@laptop?protocol=x/1", "reserved"},
		{"warren:browser@" + urlTestKey + "=", "canonical unpadded"},
		// 31 bytes, spelled canonically: only the length is wrong.
		{"warren:browser@ed25519:" + strings.Repeat("A", 42), "canonical unpadded"},
		// The last character carries two bits that must be zero.
		{"warren:browser@" + urlTestKey[:len(urlTestKey)-1] + "N", "canonical unpadded"},
		{"warren:browser@my_kid.server", "bad child node"},
		{"warren:browser@" + long + ".server", "bad child node"},
		{"warren:browser@kid." + long, "bad child node"},
		{"warren:browser@laptop#x", "percent encoded"},
		{"warren:browser@lap%74op", "percent encoded"},
		{"warren:browser@laptop\n", "whitespace is not allowed"},
		{" warren:browser@laptop", "whitespace is not allowed"},
		{"warren:browser@laptop@server", "bad node"},
		{"warren:Browser@laptop", "bad service"},
		{"warren:" + strings.Repeat("s", 33) + "@laptop", "bad service"},
		{"warren:@laptop", "empty service"},
		{"warren:browser@", "empty node"},
		{"warren:", `missing "@"`},
		{"", `missing the "warren:" prefix`},
	} {
		a, err := ParseURL(c.url)
		if err == nil {
			t.Errorf("ParseURL(%q) = %+v, want an error", c.url, a)
		} else if !strings.Contains(err.Error(), c.names) {
			t.Errorf("ParseURL(%q): error %q does not name %q", c.url, err, c.names)
		}
	}
}

func TestAddressURLRefuses(t *testing.T) {
	for _, a := range []Address{
		{Service: "chat", Node: "*"},
		{Service: "ch*", Node: "laptop"},
		{Service: "chat", Node: "laptop", Link: "tcp"},
		{Service: ChildCallerService, Node: "researcher.server"},
		{Service: "chat", Node: "laptop[tcp]"},
		{Service: "a@b", Node: "laptop"},
	} {
		if got, err := a.URL(); err == nil {
			t.Errorf("URL() of %+v = %q, want an error", a, got)
		}
	}
}
