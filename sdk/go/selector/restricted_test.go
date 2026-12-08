package selector

import (
	"encoding/base64"
	"strings"
	"testing"
)

func realKey(b byte) string {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = b + byte(i)
	}
	return KeyPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func TestRestrictedValidation(t *testing.T) {
	ka, kb := realKey(1), realKey(77)
	cases := []struct {
		name    string
		sel     NodeSelector
		ctx     Context
		wantErr string // substring; "" means valid
	}{
		{"keys", NodeSelector{Keys: []string{ka, kb}}, Restricted, ""},
		{"endorsed member", NodeSelector{Endorsed: "member"}, Restricted, ""},
		{"endorsed uid", NodeSelector{Endorsed: "ServiceName:" + uid1}, Restricted, ""},
		{"endorsed exact label", NodeSelector{Endorsed: "label:role=db"}, Restricted, ""},
		{"endorsed label glob", NodeSelector{Endorsed: "label:role=*"}, Restricted, ""},
		{"endorsed label star", NodeSelector{Endorsed: "label:*"}, Restricted, ""},
		{"label by self", NodeSelector{Endorsed: "label:role=db", By: "self"}, Restricted | MeshScoped, ""},
		{"label by key", NodeSelector{Endorsed: "label:role=db", By: ka}, Restricted, ""},
		{"keys plus platform", NodeSelector{Keys: []string{ka}, Platform: "linux/*"}, Restricted, ""},
		{"endorsed plus platform", NodeSelector{Endorsed: "member", Platform: "linux/arm64"}, Restricted, ""},
		{"keys and endorsed", NodeSelector{Keys: []string{ka}, Endorsed: "member"}, Restricted, ""},

		{"star", Everything(), Restricted, "use endorsed: member"},
		{"empty", NodeSelector{}, Restricted, "empty"},
		{"labels only", NodeSelector{Labels: "site=home"}, Restricted, "labels"},
		{"labels with keys", NodeSelector{Labels: "site=home", Keys: []string{ka}}, Restricted, "labels"},
		{"names only", NodeSelector{Names: []string{"pi"}}, Restricted, "names"},
		{"names with endorsed", NodeSelector{Names: []string{"pi"}, Endorsed: "member"}, Restricted, "names"},
		{"platform only", NodeSelector{Platform: "linux/*"}, Restricted, "needs keys or endorsed"},
		{"endorsed name", NodeSelector{Endorsed: "name:laptop"}, Restricted, "names"},
		{"endorsed bare name", NodeSelector{Endorsed: "name"}, Restricted, "names"},
		{"endorsed star", NodeSelector{Endorsed: "*"}, Restricted, "spans claim types"},
		{"endorsed member glob", NodeSelector{Endorsed: "mem*"}, Restricted, "spans claim types"},
		{"endorsed span", NodeSelector{Endorsed: "*:role=db"}, Restricted, "spans claim types"},
		{"endorsed ServiceName glob", NodeSelector{Endorsed: "ServiceName:*"}, Restricted, "full ServiceName uid"},
		{"endorsed ServiceName prefix", NodeSelector{Endorsed: "ServiceName:" + uid1[:6]}, Restricted, "full ServiceName uid"},
		{"endorsed operator", NodeSelector{Endorsed: "operator"}, Restricted, "not member"},
		{"endorsed unknown type", NodeSelector{Endorsed: "bogus:x"}, Restricted, "not member"},
		{"endorsed label empty", NodeSelector{Endorsed: "label:"}, Restricted, "no label"},
		{"endorsed label no value", NodeSelector{Endorsed: "label:role"}, Restricted, "label:<k>=<v>"},
		{"endorsed label two eq", NodeSelector{Endorsed: "label:a=b=c"}, Restricted, "label:<k>=<v>"},
		{"endorsed label bad char", NodeSelector{Endorsed: "label:a=b c"}, Restricted, "bad character"},
		{"non-canonical key", NodeSelector{Keys: []string{k1}}, Restricted, "canonical"},
		{"short key", NodeSelector{Keys: []string{"ed25519:abc"}}, Restricted, "canonical"},
		{"padded key", NodeSelector{Keys: []string{ka + "="}}, Restricted, "canonical"},
		{"key glob", NodeSelector{Keys: []string{ka[:20] + "*"}}, Restricted, "must not contain *"},
		{"by non-canonical key", NodeSelector{Endorsed: "label:a=b", By: k1}, Restricted, "canonical"},
		{"by rule", NodeSelector{Endorsed: "label:a=b", By: "rule:admin"}, Restricted, "refused inside NodePolicy accept"},
		{"by manager", NodeSelector{Endorsed: "label:a=b", By: "manager"}, Restricted, "by must be"},
		{"by on member", NodeSelector{Endorsed: "member", By: "self"}, Restricted, "only to label:"},
		{"by without endorsed", NodeSelector{Keys: []string{ka}, By: "self"}, Restricted, "needs endorsed"},
		{"bad platform", NodeSelector{Keys: []string{ka}, Platform: "["}, Restricted, "platform"},
		{"star with fields", NodeSelector{all: true, Keys: []string{ka}}, Restricted, "cannot be combined"},
	}
	for _, c := range cases {
		err := c.sel.ValidateIn(c.ctx)
		switch {
		case c.wantErr == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.wantErr != "" && err == nil:
			t.Errorf("%s: accepted", c.name)
		case c.wantErr != "" && !strings.Contains(err.Error(), c.wantErr):
			t.Errorf("%s: error %q lacks %q", c.name, err, c.wantErr)
		}
	}
}

func TestContextRules(t *testing.T) {
	byRule := NodeSelector{Endorsed: "label:role=db", By: "rule:admin"}
	cases := []struct {
		name string
		ctx  Context
		ok   bool
	}{
		{"node-scoped peer position", 0, true},
		{"mesh-scoped", MeshScoped, false},
		{"accept", InAccept, false},
		{"restricted", Restricted, false},
		{"all flags", Restricted | MeshScoped | InAccept, false},
	}
	for _, c := range cases {
		if err := byRule.ValidateIn(c.ctx); (err == nil) != c.ok {
			t.Errorf("%s: err %v", c.name, err)
		}
	}
	for _, bad := range []string{"rule:", "rule:Admin", "rule:a.b", "rule:-x", "rule:" + strings.Repeat("a", 64)} {
		s := NodeSelector{Endorsed: "label:a=b", By: bad}
		if s.Validate() == nil {
			t.Errorf("by %q accepted", bad)
		}
	}
	// Open positions keep names, labels and "*".
	for _, s := range []NodeSelector{Everything(), {Labels: "a=b"}, {Names: []string{"pi"}}, {Endorsed: "name:x"}, {Endorsed: "operator", Platform: "linux/*"}} {
		if err := s.ValidateIn(0); err != nil {
			t.Errorf("%+v: %v", s, err)
		}
		if err := s.ValidateIn(MeshScoped); err != nil {
			t.Errorf("mesh-scoped %+v: %v", s, err)
		}
	}
	// Peer rules pass the context to their node selector.
	r := PeerRule{Node: &byRule}
	if r.ValidateIn(0) != nil || r.ValidateIn(MeshScoped) == nil {
		t.Error("peer rule context")
	}
	if (PeerRules{r}).ValidateIn(0) != nil || (PeerRules{r}).ValidateIn(MeshScoped) == nil {
		t.Error("peer rules context")
	}
	if (NodeSelectors{byRule}).ValidateIn(InAccept) == nil {
		t.Error("selectors context")
	}
	if !(NodeSelectors{byRule}).MatchesIn(0, laptop()) || (NodeSelectors{byRule}).MatchesIn(MeshScoped, laptop()) {
		t.Error("MatchesIn")
	}
	// Restricted ctx refuses a "*" list even though Matches would accept it.
	if (NodeSelectors{Everything()}).MatchesIn(Restricted, laptop()) || !(NodeSelectors{Everything()}).MatchesIn(0, laptop()) {
		t.Error("MatchesIn restricted")
	}
}

func TestParseNodeSelectorRestricted(t *testing.T) {
	ka := realKey(9)
	ok := []struct{ name, got string }{
		{"yaml keys", "keys: [" + ka + "]"},
		{"yaml endorsed", "endorsed: member"},
	}
	for _, c := range ok {
		if _, err := ParseNodeSelectorYAML([]byte(c.got), Restricted); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
	if _, err := ParseNodeSelectorJSON([]byte(`{"endorsed":"label:a=b","by":"`+ka+`"}`), Restricted|MeshScoped); err != nil {
		t.Error(err)
	}
	bad := []string{"*", "site=home"}
	for _, b := range bad {
		if _, err := ParseNodeSelector(b, Restricted); err == nil {
			t.Errorf("string %q accepted in restricted", b)
		}
	}
	if _, err := ParseNodeSelector("*", 0); err != nil {
		t.Error(err)
	}
	if _, err := ParseNodeSelectorYAML([]byte("names: [pi]"), Restricted); err == nil {
		t.Error("yaml names accepted")
	}
	if _, err := ParseNodeSelectorJSON([]byte(`{"labels":"a=b"}`), Restricted); err == nil {
		t.Error("json labels accepted")
	}
	if _, err := ParseNodeSelectorJSON([]byte(`{"keys":["`+ka+`"],"junk":1}`), Restricted); err == nil {
		t.Error("unknown field accepted")
	}
}

func TestCheckAcceptRule(t *testing.T) {
	ka := realKey(3)
	cases := []struct {
		name  string
		rule  string
		kinds []string
		from  NodeSelector
		ok    bool
	}{
		{"admin star keys", "admin", []string{"*"}, NodeSelector{Keys: []string{ka}}, true},
		{"unnamed", "", []string{"Program"}, NodeSelector{Endorsed: "member"}, true},
		{"narrow endorsed", "ops", []string{"Program", "Service"}, NodeSelector{Endorsed: "label:role=ops"}, true},
		{"logs and status", "viewer", ReadKinds, NodeSelector{Endorsed: "member"}, true},
		{"star with endorsed", "x", []string{"*"}, NodeSelector{Endorsed: "member"}, false},
		{"star with keys and endorsed", "x", []string{"*"}, NodeSelector{Keys: []string{ka}, Endorsed: "member"}, false},
		{"star with platform", "x", []string{"*"}, NodeSelector{Keys: []string{ka}, Platform: "linux/*"}, false},
		{"NodePolicy with endorsed", "x", []string{"Program", "NodePolicy"}, NodeSelector{Endorsed: "member"}, false},
		{"NodePolicy with keys", "x", []string{"NodePolicy"}, NodeSelector{Keys: []string{ka}}, true},
		{"bad name", "Admin", []string{"*"}, NodeSelector{Keys: []string{ka}}, false},
		{"no kinds", "x", nil, NodeSelector{Keys: []string{ka}}, false},
		{"empty kind", "x", []string{""}, NodeSelector{Keys: []string{ka}}, false},
		{"names refused", "x", []string{"Program"}, NodeSelector{Names: []string{"pi"}}, false},
		{"star refused", "x", []string{"Program"}, Everything(), false},
		{"by rule refused", "x", []string{"Program"}, NodeSelector{Endorsed: "label:a=b", By: "rule:admin"}, false},
		{"empty from", "x", []string{"Program"}, NodeSelector{}, false},
	}
	for _, c := range cases {
		if err := CheckAcceptRule(c.rule, c.kinds, c.from); (err == nil) != c.ok {
			t.Errorf("%s: err %v", c.name, err)
		}
	}
	if len(ReadKinds) != 2 || ReadKinds[0] != "logs" || ReadKinds[1] != "status" {
		t.Error("ReadKinds")
	}
}

func TestValidUID(t *testing.T) {
	for in, want := range map[string]bool{
		uid1: true, uid2: true, "": false, "q7k2": false, uid1 + "a": false,
		strings.ToUpper(uid1): false, strings.Repeat("1", 32): false, strings.Repeat("a", 31) + "-": false,
	} {
		if ValidUID(in) != want {
			t.Errorf("ValidUID(%q)", in)
		}
	}
}

// childNode is a node hosting the children of the tests below.
func childPeer(service, child string) Peer {
	return Peer{Service: service, Child: child, Node: fakeNode{name: "server", key: realKey(5), platform: "linux/amd64",
		labels: map[string]string{"site": "home"}, held: map[string][]string{"self": {"member"}}}, ServiceNameUIDs: []string{uid1}, Verified: true,
		Labels: map[string]string{"app": "x"}}
}

func TestChildCallers(t *testing.T) {
	caller := childPeer("-", "researcher")
	nodeCaller := childPeer("x", "")
	nodeCaller.Node = caller.Node
	other := childPeer("-", "writer")
	cases := []struct {
		name string
		rule PeerRule
		peer Peer
		want bool
	}{
		{"exact child", PeerRule{Address: "*@researcher.server"}, caller, true},
		{"explicit dash", PeerRule{Address: "-@researcher.server"}, caller, true},
		{"any child of node", PeerRule{Address: "*@*.server"}, caller, true},
		{"any child anywhere", PeerRule{Address: "*@*.*"}, caller, true},
		{"child glob", PeerRule{Address: "-@res*.server"}, caller, true},
		{"other child", PeerRule{Address: "*@researcher.server"}, other, false},
		{"wrong node", PeerRule{Address: "*@researcher.pi"}, caller, false},
		{"star does not match a child", PeerRule{Address: "*@*"}, caller, false},
		{"named service star", PeerRule{Address: "x@*"}, childPeer("x", "researcher"), false},
		{"node name does not match a child", PeerRule{Address: "*@server"}, caller, false},
		{"child name alone does not match", PeerRule{Address: "*@researcher"}, caller, false},
		{"key does not match a child", PeerRule{Address: "*@" + caller.Node.Key()}, caller, false},
		{"key glob does not match a child", PeerRule{Address: "*@ed25519:*"}, caller, false},
		{"dotted pattern never matches a node", PeerRule{Address: "*@*.*"}, nodeCaller, false},
		{"dotted pattern never matches a node 2", PeerRule{Address: "*@researcher.server"}, nodeCaller, false},
		{"star matches the node", PeerRule{Address: "*@*"}, nodeCaller, true},
		{"dash service does not match a node", PeerRule{Address: "-@*"}, nodeCaller, false},
		{"child service in directory", PeerRule{Address: "session@researcher.server"}, childPeer("session", "researcher"), true},
		{"node selector never matches", PeerRule{Node: ptr(Everything())}, caller, false},
		{"node selector with address never matches", PeerRule{Address: "*@*.*", Node: ptr(Everything())}, caller, false},
		{"node selector keys never match", PeerRule{Node: &NodeSelector{Keys: []string{caller.Node.Key()}}}, caller, false},
		{"labels never match", PeerRule{Labels: "app=x"}, caller, false},
		{"empty-valued label requirement never matches", PeerRule{Labels: "!zzz"}, caller, false},
		{"labels with address never match", PeerRule{Address: "*@*.*", Labels: "app=x"}, caller, false},
		{"serviceName never matches", PeerRule{ServiceName: uid1}, caller, false},
		{"verified true never matches", PeerRule{Verified: bptr(true)}, caller, false},
		{"verified false never matches", PeerRule{Verified: bptr(false)}, caller, false},
		{"name star alone does not reach a child", PeerRule{Name: "*"}, caller, false},
		{"protocol alone does not reach a child", PeerRule{Protocol: "http"}, caller, false},
		{"name with dotted address", PeerRule{Address: "*@*.*", Name: "-"}, caller, true},
		{"name dash alone", PeerRule{Name: "-"}, caller, false},
		{"operator never", PeerRule{Operator: true}, caller, false},
		{"same rule on a node", PeerRule{Node: &NodeSelector{Keys: []string{caller.Node.Key()}}}, nodeCaller, true},
	}
	for _, c := range cases {
		if got := c.rule.Matches(c.peer); got != c.want {
			t.Errorf("%s: got %v", c.name, got)
		}
	}
	// A child needs its node facts for an address.
	noNode := caller
	noNode.Node = nil
	if (PeerRule{Address: "*@*.*"}).Matches(noNode) {
		t.Error("child without node facts matched")
	}
}

func TestAddressChildMatching(t *testing.T) {
	cases := []struct {
		addr, svc, child, node string
		want                   bool
	}{
		{"*@researcher.server", "x", "researcher", "server", true},
		{"x@*.server", "x", "w", "server", true},
		{"x@*.server", "y", "w", "server", false},
		{"x@r*.a*", "x", "rs", "ab", true},
		{"x@*", "x", "r", "server", false},
		{"x@server", "x", "r", "server", false},
		{"x@ed25519:*", "x", "r", "server", false},
	}
	for _, c := range cases {
		a, err := ParseAddress(c.addr)
		if err != nil {
			t.Fatal(c.addr, err)
		}
		if got := a.MatchesChild(c.svc, c.child, c.node); got != c.want {
			t.Errorf("%s vs %s.%s: got %v", c.addr, c.child, c.node, got)
		}
	}
}

func TestParseRemoteFrom(t *testing.T) {
	const tls, key = "laptop", "ed25519:KEY"
	good := []struct {
		from string
		want Caller
	}{
		{"notes@laptop", Caller{Service: "notes", Node: "laptop"}},
		{"notes@" + key, Caller{Service: "notes", Node: "laptop"}},
		{"-@researcher.laptop", Caller{Service: "-", Child: "researcher", Node: "laptop"}},
		{"-@a-b1.laptop", Caller{Service: "-", Child: "a-b1", Node: "laptop"}},
	}
	for _, c := range good {
		got, err := ParseRemoteFrom(c.from, tls, key)
		if err != nil || got != c.want {
			t.Errorf("%q: %+v, %v", c.from, got, err)
		}
		if got.IsChild() != (c.want.Child != "") {
			t.Errorf("%q: IsChild", c.from)
		}
	}
	bad := []string{
		"", "notes", "notes@", "@laptop", "notes@pi", "notes@pi.laptop2", "notes@x.pi", "admin@laptop", "admin@researcher.laptop",
		"-@laptop", "-@" + key, "notes@researcher.laptop", "-@Bad.laptop", "-@.laptop", "-@a.b.laptop", "-@pi", "-@researcher.pi",
		"Notes@laptop", "notes@laptop@x", "-@researcher." + key, "notes@laptop.laptop",
	}
	for _, b := range bad {
		if c, err := ParseRemoteFrom(b, tls, key); err == nil {
			t.Errorf("%q accepted: %+v", b, c)
		}
	}
	// An empty key never matches an empty node part.
	if _, err := ParseRemoteFrom("notes@", "laptop", ""); err == nil {
		t.Error("empty node accepted")
	}
}

func TestNoCollisionSuffix(t *testing.T) {
	for _, a := range []string{"notes@pi~2", "notes@*~2", "notes@pi~"} {
		if _, err := ParseAddress(a); err == nil {
			t.Errorf("%q accepted", a)
		}
	}
}

func TestParseRemoteFromBoundsChildName(t *testing.T) {
	for _, from := range []string{"svc@", "-@"} {
		if _, err := ParseRemoteFrom(from, "", ""); err == nil {
			t.Errorf("%q accepted with an empty node part", from)
		}
		if _, err := ParseRemoteFrom(from, "server", ""); err == nil {
			t.Errorf("%q accepted", from)
		}
	}
	long := strings.Repeat("a", MaxChildName+1)
	if _, err := ParseRemoteFrom("-@"+long+".server", "server", ""); err == nil {
		t.Error("child name over 24 bytes accepted")
	}
	ok := strings.Repeat("a", MaxChildName)
	if _, err := ParseRemoteFrom("-@"+ok+".server", "server", ""); err != nil {
		t.Errorf("24 byte child name refused: %v", err)
	}
}

func TestChildNamesUseDNSLabelRule(t *testing.T) {
	for _, bad := range []string{"a_b", "-a", "a-", "A"} {
		if _, err := ParseRemoteFrom("-@"+bad+".server", "server", ""); err == nil {
			t.Errorf("child %q accepted", bad)
		}
	}
	if _, err := ParseRemoteFrom("-@a-b.server", "server", ""); err != nil {
		t.Error(err)
	}
}
