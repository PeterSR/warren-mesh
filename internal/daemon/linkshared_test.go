package daemon

import (
	"encoding/json"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func linkWith(config, shared any) Manifest {
	spec := map[string]any{"program": "tcp"}
	if config != nil {
		spec["config"] = config
	}
	if shared != nil {
		spec["shared"] = shared
	}
	return man(object.KindLink, "tcp", spec)
}

// A change to only a Link's shared section replaces the role (so the plugin
// is restarted with it), and so does one to only its config.
func TestLinkSharedChangeRestartsRole(t *testing.T) {
	d := start(t, tmp(t))
	apply(t, d, man(object.KindExternalProgram, "tcp", map[string]any{}), linkWith(map[string]any{"self": "a"}, map[string]any{"marker": "x"}))
	first := d.node.Links()["tcp"]
	if first == nil {
		t.Fatal("no link role")
	}
	apply(t, d, linkWith(map[string]any{"self": "a"}, map[string]any{"marker": "x"}))
	if d.node.Links()["tcp"] != first {
		t.Fatal("an unchanged Link was replaced")
	}
	apply(t, d, linkWith(map[string]any{"self": "a"}, map[string]any{"marker": "y"}))
	second := d.node.Links()["tcp"]
	if second == first {
		t.Fatal("changing only shared did not replace the role")
	}
	apply(t, d, linkWith(map[string]any{"self": "b"}, map[string]any{"marker": "y"}))
	if d.node.Links()["tcp"] == second {
		t.Fatal("changing only config did not replace the role")
	}
}

// The program digest covers shared, so a Program that fills a Link restarts
// when only shared changes, and is not mistaken across the two sections.
func TestProgramDigestCoversLinkShared(t *testing.T) {
	d := start(t, tmp(t))
	digest := func(config, shared string) string {
		p := &program{Name: "tcp", Spec: supervisor.ProgramSpec{Path: "/bin/true"}, LinkConfig: json.RawMessage(config), LinkShared: json.RawMessage(shared)}
		c, problem := d.desired(p)
		if problem != "" {
			t.Fatal(problem)
		}
		return c.Digest
	}
	base := digest(`{"a":1}`, "")
	if digest(`{"a":1}`, `{"b":2}`) == base {
		t.Error("shared is not in the digest")
	}
	if digest(`{"a":1}`, `{"b":2}`) == digest(`{"a":1,"b":2}`, "") {
		t.Error("shared and config are not told apart")
	}
	if digest(`{"a":1}`, "") != base {
		t.Error("the digest is not stable")
	}
}
