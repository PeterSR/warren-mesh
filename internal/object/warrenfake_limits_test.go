package object_test

import (
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/warrenfake"
)

// TestWarrenFakeStatusRulesMatch holds the SDK's Warren fake (which cannot
// import this package) to the real Status limits and name grammar, so a
// program tested against the fake meets the same refusals from Warren.
func TestWarrenFakeStatusRulesMatch(t *testing.T) {
	for _, c := range []struct {
		name      string
		fake, own int
	}{
		{"MaxPayload", warrenfake.MaxPayload, object.MaxPayload},
		{"MaxStatusName", warrenfake.MaxStatusName, object.MaxStatusName},
		{"MaxNodeScopedName", warrenfake.MaxNodeScopedName, object.MaxNodeScopedName},
		{"MaxStatusDetail", warrenfake.MaxStatusDetail, object.MaxStatusDetail},
	} {
		if c.fake != c.own {
			t.Errorf("%s: the fake says %d, Warren %d", c.name, c.fake, c.own)
		}
	}
	uid := strings.Repeat("a", 32)
	names := []string{
		"x.example.endpoint", "x.example.a-b-1", "x.example.endpoint." + uid, "x.example.endpoint." + uid + "a",
		"x.example.a.b.c", "x.example.Endpoint", "x.example.end_point", "x.example.", "x.example." + strings.Repeat("a", 63),
		"x.example." + strings.Repeat("a", 64), "x.example.endpoint.short", "x..endpoint", "x.Example.endpoint", "x.-ex.endpoint",
		"x.ex-.endpoint", "x." + strings.Repeat("a", 24) + ".endpoint", "x." + strings.Repeat("a", 25) + ".endpoint",
		"endpoint", "y.example.endpoint", "", "x", "x.example", "x.example.endpoint.", "x.example.e" + strings.Repeat("a", 120),
	}
	for _, n := range names {
		real, err := object.ParseStatusName(n)
		program, ferr := warrenfake.ParseStatusName(n)
		if (err == nil) != (ferr == nil) {
			t.Errorf("%q: Warren says %v, the fake says %v", n, err, ferr)
			continue
		}
		if err == nil && real.Program != program {
			t.Errorf("%q: program %q, the fake says %q", n, real.Program, program)
		}
	}
}
