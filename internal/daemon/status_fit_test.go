//go:build unix

package daemon

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
)

// Whatever a Status of this node is made of, it is published with its true
// state: a peer never keeps an old "running" because the new Status could not
// be signed. These are the audit probes, sent straight to the publish path.
func TestOversizedOwnStatusIsPublishedWithItsState(t *testing.T) {
	long := strings.Repeat("é", 256)
	many := make([]supervisor.Status, 250)
	for i := range many {
		many[i] = supervisor.Status{ID: "web", Instance: fmt.Sprintf("i%d", i), State: supervisor.StateRunning, Restarts: i,
			Spec: specD1, Error: long, LastExit: &supervisor.Exit{Reason: long, Signal: "SIGKILL"}}
	}
	huge := strings.Repeat("s", 300<<10)
	policy := make([]json.RawMessage, 200)
	for i := range policy {
		policy[i], _ = json.Marshal(map[string]string{"selector": strings.Repeat("p", 1500)})
	}
	stale := make([]string, 250)
	for i := range stale {
		stale[i] = strings.Repeat("t", 600)
	}
	cases := []struct {
		name string
		body any
		keep string // a field that must survive, when the shrink keeps fields
	}{
		{"program.signal", ProgramStatus{State: "running", Enabled: true, Instances: []supervisor.Status{{ID: "web", Instance: "i1", State: "running", LastExit: &supervisor.Exit{Signal: huge}}}, LastExit: &supervisor.Exit{Signal: huge}}, ""},
		{"program.spec", ProgramStatus{State: "running", Enabled: true, Instances: []supervisor.Status{{ID: "web", Instance: "i1", State: "running", Spec: huge}}}, ""},
		{"program.many", ProgramStatus{State: "running", Enabled: true, Instances: many}, "instances"},
		{"node.summary", map[string]any{"state": "running", "policy": map[string]any{"accept": policy, "staleBy": stale}}, "policy"},
	}
	a := meshOf(t, "laptop")[0]
	self := a.d.Node().Self()
	for _, c := range cases {
		o := statusObject(self, c.name, c.body)
		if len(o.Body) <= object.StatusBodyBudget {
			t.Fatalf("%s: the probe is only %d bytes, not over the budget", c.name, len(o.Body))
		}
		if _, err := a.d.Node().Engine().Publish(o, false); err != nil {
			t.Fatalf("%s: not published: %v", c.name, err)
		}
		id := object.Identity{Kind: object.KindStatus, Scope: self, Name: c.name}
		_, v, err := a.d.Node().Store().VersionBlob(id.Key(), id.Scope)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		var body struct {
			State     string            `json:"state"`
			Detail    string            `json:"detail"`
			Instances []json.RawMessage `json:"instances"`
			Omitted   int               `json:"instancesOmitted"`
		}
		if err := json.Unmarshal(v.Object.Body, &body); err != nil || body.State != "running" {
			t.Fatalf("%s: state %q, %v", c.name, body.State, err)
		}
		if len(v.Object.Body) > object.StatusBodyBudget {
			t.Fatalf("%s: published %d bytes", c.name, len(v.Object.Body))
		}
		if c.keep != "" {
			var fields map[string]json.RawMessage
			if json.Unmarshal(v.Object.Body, &fields); fields[c.keep] == nil {
				t.Fatalf("%s: %q was dropped, the shrink should have kept it", c.name, c.keep)
			}
		}
		if c.name == "program.many" && len(body.Instances) != len(many) {
			t.Fatalf("the instances were not kept as a count: %d of %d", len(body.Instances), len(many))
		}
	}
}

// A large committed policy is bounded by size in the node summary, which
// stays signable and says how many rules it left out.
func TestSummaryBoundsPolicyRulesBySize(t *testing.T) {
	a := meshOf(t, "laptop")[0]
	var rules []map[string]any
	keys := make([]string, 200)
	for i := range keys {
		keys[i] = a.d.Node().Self()
	}
	for i := range 8 {
		rules = append(rules, map[string]any{"name": fmt.Sprintf("r%d", i), "kinds": []string{"Program"}, "from": map[string]any{"keys": keys}})
	}
	a.grant(t, false, rules...)
	got := a.d.Summary().Policy
	size := 0
	for _, r := range got.Accept {
		size += len(r)
	}
	if size > maxSummaryPolicyBytes || len(got.Accept) == 0 || len(got.Accept) == len(rules) || got.AcceptMore != len(rules)-len(got.Accept) {
		t.Fatalf("%d rules of %d bytes kept, %d omitted", len(got.Accept), size, got.AcceptMore)
	}
}
