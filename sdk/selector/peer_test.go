package selector

import (
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const (
	uid1 = "q7k2f7234567abcdefghijklmnopqrst"
	uid2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	uid3 = "cccccccccccccccccccccccccccccccc"
)

func bptr(b bool) *bool { return &b }

func notesPeer() Peer {
	n := laptop()
	return Peer{
		Service:         "notes",
		Labels:          map[string]string{"app": "notes", "tier": "core"},
		Protocols:       []string{"http", "grpc"},
		Verified:        true,
		ServiceNameUIDs: []string{uid1, uid2},
		Node:            n,
	}
}

func TestPeerRuleMatches(t *testing.T) {
	p := notesPeer()
	op := notesPeer()
	op.Operator = true
	notVerified := notesPeer()
	notVerified.Verified = false
	noUID := notesPeer()
	noUID.ServiceNameUIDs = nil
	noNode := notesPeer()
	noNode.Node = nil

	cases := []struct {
		name string
		rule PeerRule
		peer Peer
		want bool
	}{
		{"empty matches nothing", PeerRule{}, p, false},
		{"address", PeerRule{Address: "notes@laptop"}, p, true},
		{"address by key", PeerRule{Address: "notes@" + k1}, p, true},
		{"address wrong node", PeerRule{Address: "notes@pi"}, p, false},
		{"address glob", PeerRule{Address: "*@*"}, p, true},
		{"address needs node facts", PeerRule{Address: "*@*"}, noNode, false},
		{"bad address matches nothing", PeerRule{Address: "nonsense"}, p, false},
		{"name", PeerRule{Name: "no*"}, p, true},
		{"name miss", PeerRule{Name: "x*"}, p, false},
		{"labels", PeerRule{Labels: "app=notes,tier in (core)"}, p, true},
		{"labels miss", PeerRule{Labels: "app=other"}, p, false},
		{"protocol", PeerRule{Protocol: "grpc"}, p, true},
		{"protocol miss", PeerRule{Protocol: "ws"}, p, false},
		{"protocol exact not glob", PeerRule{Protocol: "gr*"}, p, false},
		{"verified true", PeerRule{Verified: bptr(true)}, p, true},
		{"verified true miss", PeerRule{Verified: bptr(true)}, notVerified, false},
		{"verified false", PeerRule{Verified: bptr(false)}, notVerified, true},
		{"verified false miss", PeerRule{Verified: bptr(false)}, p, false},
		{"serviceName first", PeerRule{ServiceName: uid1}, p, true},
		{"serviceName second claim", PeerRule{ServiceName: uid2}, p, true},
		{"serviceName other uid", PeerRule{ServiceName: uid3}, p, false},
		{"serviceName prefix is not a uid", PeerRule{ServiceName: uid1[:8]}, p, false},
		{"serviceName no claims", PeerRule{ServiceName: uid1}, noUID, false},
		{"node selector", PeerRule{Node: &NodeSelector{Labels: "site=home"}}, p, true},
		{"node selector miss", PeerRule{Node: &NodeSelector{Labels: "site=work"}}, p, false},
		{"node selector needs node", PeerRule{Node: &NodeSelector{Labels: "site=home"}}, noNode, false},
		{"node everything", PeerRule{Node: ptr(Everything())}, p, true},
		{"operator only, not operator", PeerRule{Operator: true}, p, false},
		{"operator only, operator", PeerRule{Operator: true}, op, true},
		{"operator false does not restrict", PeerRule{Name: "notes", Operator: false}, op, true},
		{"AND all", PeerRule{Address: "notes@laptop", Name: "notes", Labels: "app=notes", Protocol: "http", Verified: bptr(true), ServiceName: uid1, Node: &NodeSelector{Endorsed: "member"}, Operator: true}, op, true},
		{"AND one fails", PeerRule{Address: "notes@laptop", Name: "notes", Protocol: "ws"}, p, false},
	}
	for _, c := range cases {
		if got := c.rule.Matches(c.peer); got != c.want {
			t.Errorf("%s: got %v", c.name, got)
		}
	}

	rules := PeerRules{{Name: "x"}, {Protocol: "http"}}
	if !rules.Matches(p) {
		t.Error("rules should OR")
	}
	if (PeerRules{{Name: "x"}}).Matches(p) || (PeerRules{}).Matches(p) || PeerRules(nil).Matches(p) {
		t.Error("rules should not match")
	}
}

func ptr[T any](v T) *T { return &v }

func TestPeerRuleDecode(t *testing.T) {
	good := []struct {
		name, in string
		want     PeerRule
	}{
		{"shorthand", `notes@laptop`, PeerRule{Address: "notes@laptop"}},
		{"shorthand link", `notes@laptop[tcp]`, PeerRule{Address: "notes@laptop[tcp]"}},
		{"map", "address: notes@*\nname: no*\nlabels: app=notes\nprotocol: http\nverified: false\nserviceName: " + uid1 + "\nnode:\n  labels: form=server\noperator: true\n",
			PeerRule{Address: "notes@*", Name: "no*", Labels: "app=notes", Protocol: "http", Verified: bptr(false), ServiceName: uid1, Node: &NodeSelector{Labels: "form=server"}, Operator: true}},
		{"node shorthand", "node: form=server", PeerRule{Node: &NodeSelector{Labels: "form=server"}}},
		{"node star", "node: '*'", PeerRule{Node: ptr(Everything())}},
		{"node map", "node:\n  endorsed: label:a=b\n  by: rule:admin\n", PeerRule{Node: &NodeSelector{Endorsed: "label:a=b", By: "rule:admin"}}},
		{"operator only", "operator: true", PeerRule{Operator: true}},
	}
	for _, c := range good {
		var y PeerRule
		if err := yaml.Unmarshal([]byte(c.in), &y); err != nil {
			t.Errorf("yaml %s: %v", c.name, err)
		} else if !reflect.DeepEqual(y, c.want) {
			t.Errorf("yaml %s: got %+v", c.name, y)
		}
		var raw any
		if err := yaml.Unmarshal([]byte(c.in), &raw); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(raw)
		var j PeerRule
		if err := json.Unmarshal(b, &j); err != nil {
			t.Errorf("json %s: %v", c.name, err)
		} else if !reflect.DeepEqual(j, c.want) {
			t.Errorf("json %s: got %+v", c.name, j)
		}
	}
	bad := []struct{ name, yml, js string }{
		{"unknown field", "name: a\nbogus: 1", `{"name":"a","bogus":1}`},
		{"unknown node field", "node:\n  bogus: 1", `{"node":{"bogus":1}}`},
		{"empty map", "{}", `{}`},
		{"empty string", `""`, `""`},
		{"bad address", "notes", `"notes"`},
		{"bad name", "name: 'A B'", `{"name":"A B"}`},
		{"bad labels", "labels: 'a b'", `{"labels":"a b"}`},
		{"serviceName old form", "serviceName: notes#7Qk2", `{"serviceName":"notes#7Qk2"}`},
		{"serviceName prefix", "serviceName: q7k2", `{"serviceName":"q7k2"}`},
		{"serviceName glob", "serviceName: 'q7k2*'", `{"serviceName":"q7k2*"}`},
		{"serviceName uppercase", "serviceName: Q7k2f7234567abcdefghijklmnopqrst", `{"serviceName":"Q7k2f7234567abcdefghijklmnopqrst"}`},
		{"verified not bool", "verified: maybe", `{"verified":"maybe"}`},
		{"list", "[a, b]", `["a"]`},
	}
	for _, c := range bad {
		var y PeerRule
		if err := yaml.Unmarshal([]byte(c.yml), &y); err == nil {
			t.Errorf("yaml %s accepted: %+v", c.name, y)
		}
		var j PeerRule
		if err := json.Unmarshal([]byte(c.js), &j); err == nil {
			t.Errorf("json %s accepted: %+v", c.name, j)
		}
	}
}

func TestPeerRulesInStruct(t *testing.T) {
	var d struct {
		Allow PeerRules `yaml:"allow"`
		Nodes NodeSelector
	}
	src := "allow:\n  - notes@laptop\n  - {name: web, protocol: http}\n  - node: {endorsed: member}\n"
	if err := yaml.Unmarshal([]byte(src), &d); err != nil {
		t.Fatal(err)
	}
	if len(d.Allow) != 3 || d.Allow[0].Address != "notes@laptop" || d.Allow[1].Protocol != "http" || d.Allow[2].Node.Endorsed != "member" {
		t.Errorf("got %+v", d.Allow)
	}
}

func TestPeerRuleMarshal(t *testing.T) {
	for _, r := range []PeerRule{
		{Address: "notes@laptop"},
		{Name: "x", Verified: bptr(true), Node: &NodeSelector{Labels: "a=b"}, Operator: true},
	} {
		b, _ := json.Marshal(r)
		var j PeerRule
		if err := json.Unmarshal(b, &j); err != nil || !reflect.DeepEqual(j, r) {
			t.Errorf("json %s: %v %+v", b, err, j)
		}
		y, _ := yaml.Marshal(r)
		var yy PeerRule
		if err := yaml.Unmarshal(y, &yy); err != nil || !reflect.DeepEqual(yy, r) {
			t.Errorf("yaml %s: %v %+v", y, err, yy)
		}
	}
	b, _ := json.Marshal(PeerRule{Address: "a@b"})
	if string(b) != `"a@b"` {
		t.Errorf("shorthand: %s", b)
	}
}

func TestTrustWarnings(t *testing.T) {
	rules := PeerRules{
		{Address: "notes@laptop"},
		{Node: &NodeSelector{Labels: "form=server"}},
		{Name: "x", Node: &NodeSelector{Labels: "form=server", Endorsed: "member"}},
		{Node: &NodeSelector{Labels: "form=server", Keys: []string{k1}}},
		{Node: &NodeSelector{Labels: "form=server", Names: []string{"pi"}}},
		{Labels: "form=server"},
		{Node: &NodeSelector{Labels: "a=b", Platform: "linux/*"}},
		{Node: ptr(Everything())},
		{Node: &NodeSelector{Names: []string{"pi"}}},
	}
	w := TrustWarnings(rules)
	if len(w) != 2 {
		t.Fatalf("got %d warnings: %q", len(w), w)
	}
	if !strings.HasPrefix(w[0], "rule 1:") || !strings.HasPrefix(w[1], "rule 6:") {
		t.Errorf("wrong rules flagged: %q", w)
	}
	if TrustWarnings(nil) != nil {
		t.Error("nil rules should give no warnings")
	}
	nw := NodeTrustWarnings(NodeSelectors{{Labels: "a=b"}, {Labels: "a=b", Endorsed: "member"}, Everything(), {Keys: []string{k1}}})
	if len(nw) != 1 || !strings.HasPrefix(nw[0], "selector 0:") {
		t.Errorf("got %q", nw)
	}
}

func TestPeerRuleQuery(t *testing.T) {
	rules := []PeerRule{
		{Address: "notes@laptop[tcp]"},
		{Name: "no*", Labels: "app=notes,t in (a,b)", Protocol: "http", Verified: bptr(false), ServiceName: uid1, Operator: true},
		{Verified: bptr(true)},
		{Node: &NodeSelector{Labels: "a=b", Endorsed: "label:*", By: "rule:admin", Names: []string{"a*", "b"}, Keys: []string{k1, "ed25519:zz"}, Platform: "linux/*"}},
		{Node: ptr(Everything())},
		{Node: &NodeSelector{Endorsed: "label:a=b", By: k1}},
	}
	for _, r := range rules {
		q := r.Query()
		// Go through encoding so reserved characters are tested.
		parsed, err := url.ParseQuery(q.Encode())
		if err != nil {
			t.Fatal(err)
		}
		got, err := PeerRuleFromQuery(parsed)
		if err != nil {
			t.Errorf("%+v: %v", r, err)
			continue
		}
		if !reflect.DeepEqual(got, r) {
			t.Errorf("round trip: want %+v got %+v", r, got)
		}
		if !reflect.DeepEqual(got.Query(), q) {
			t.Errorf("query round trip differs: %v vs %v", got.Query(), q)
		}
	}
	empty, err := PeerRuleFromQuery(url.Values{"watch": {"1"}, "selector": {"x"}})
	if err != nil || !reflect.DeepEqual(empty, PeerRule{}) {
		t.Errorf("unrelated params: %v %+v", err, empty)
	}
	for _, bad := range []string{"verified=maybe", "operator=2", "address=nonsense", "labels=a+b", "serviceName=notes",
		"node=foo", "node.by=manager", "node.endorsed=member&node.by=self", "node.keys=abc", "node.names=a,,b", "node.labels=a+b", "name=A", "node.endorsed=x&node.by=bob"} {
		q, _ := url.ParseQuery(bad)
		if _, err := PeerRuleFromQuery(q); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
