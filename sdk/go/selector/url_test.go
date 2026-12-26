package selector

import (
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

const urlTestKey = "ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM"

func TestParseURL(t *testing.T) {
	for _, c := range []struct{ url, service, node string }{
		{"warren:browser@laptop", "browser", "laptop"},
		{"warren:browser@researcher.server", "browser", "researcher.server"},
		{"warren:browser@" + urlTestKey, "browser", urlTestKey},
	} {
		a, err := ParseURL(c.url)
		if err != nil || a != (Address{Service: c.service, Node: c.node}) {
			t.Errorf("ParseURL(%q) = %+v, %v", c.url, a, err)
			continue
		}
		if got, err := a.URL(); err != nil || got != c.url {
			t.Errorf("URL() of %q = %q, %v", c.url, got, err)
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
		{"browser@laptop", "prefix"},
		{"WARREN:browser@laptop", "lower case"},
		{"warren://browser@laptop", `write "warren:browser@laptop"`},
		{"warren:browser", "@"},
		{"warren:*@laptop", "wildcard"},
		{"warren:browser@*", "wildcard"},
		{"warren:-@researcher.server", `"-"`},
		{"warren:browser@laptop[tcp]", "link"},
		{"warren:browser@laptop?protocol=x/1", "?"},
		{"warren:browser@" + urlTestKey + "=", "key"},
		{"warren:browser@" + urlTestKey[:len(urlTestKey)-1], "key"},
		// The last character carries two bits that must be zero.
		{"warren:browser@" + urlTestKey[:len(urlTestKey)-1] + "N", "key"},
		{"warren:browser@my_kid.server", "child"},
		{"warren:browser@" + long + ".server", "child"},
		{"warren:browser@kid." + long, "child"},
		{"warren:browser@laptop#x", "#"},
		{"warren:browser@lap%74op", "%"},
		{"warren:browser@laptop\n", "whitespace"},
		{" warren:browser@laptop", "whitespace"},
		{"warren:browser@laptop@server", "node"},
		{"warren:@laptop", "service"},
		{"warren:browser@", "node"},
		{"warren:", "@"},
		{"", "prefix"},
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
	} {
		if got, err := a.URL(); err == nil {
			t.Errorf("URL() of %+v = %q, want an error", a, got)
		}
	}
}
