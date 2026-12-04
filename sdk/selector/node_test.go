package selector

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type fakeNode struct {
	name, key, platform string
	labels              map[string]string
	held                map[string][]string // by -> claims
}

func (f fakeNode) Name() string              { return f.name }
func (f fakeNode) Key() string               { return f.key }
func (f fakeNode) Labels() map[string]string { return f.labels }
func (f fakeNode) Platform() string          { return f.platform }
func (f fakeNode) HasClaim(pattern, by string) bool {
	for _, c := range f.held[by] {
		if ClaimMatches(pattern, c) {
			return true
		}
	}
	return false
}

func laptop() fakeNode {
	return fakeNode{
		name: "laptop", key: k1, platform: "linux/amd64",
		labels: map[string]string{"form": "server", "site": "home"},
		held: map[string][]string{
			"":           {"member"}, // non-label claims: by is "" (the HasClaim contract)
			"self":       {"label:site=home"},
			"rule:admin": {"label:role=db"},
			k1:           {"label:role=lead"},
		},
	}
}

func TestNodeSelectorMatches(t *testing.T) {
	n := laptop()
	cases := []struct {
		name string
		sel  NodeSelector
		want bool
	}{
		{"everything", Everything(), true},
		{"zero value matches nothing", NodeSelector{}, false},
		{"labels", NodeSelector{Labels: "form=server"}, true},
		{"labels miss", NodeSelector{Labels: "form=desktop"}, false},
		{"labels multi", NodeSelector{Labels: "form=server,site in (home,work)"}, true},
		{"bad labels matches nothing", NodeSelector{Labels: "a b"}, false},
		{"endorsed default self", NodeSelector{Endorsed: "label:site=home"}, true},
		{"endorsed glob", NodeSelector{Endorsed: "label:*"}, true},
		{"endorsed explicit self", NodeSelector{Endorsed: "label:site=home", By: "self"}, true},
		{"endorsed by rule held by self only", NodeSelector{Endorsed: "label:site=home", By: "rule:admin"}, false},
		{"endorsed by rule", NodeSelector{Endorsed: "label:role=db", By: "rule:admin"}, true},
		{"endorsed by other rule", NodeSelector{Endorsed: "label:role=db", By: "rule:other"}, false},
		{"endorsed by self role", NodeSelector{Endorsed: "label:role=db"}, false},
		{"endorsed by key", NodeSelector{Endorsed: "label:role=lead", By: k1}, true},
		{"endorsed by other key", NodeSelector{Endorsed: "label:role=lead", By: "ed25519:zzz"}, false},
		{"by on non-label claim matches nothing", NodeSelector{Endorsed: "member", By: "self"}, false},
		{"by without endorsed", NodeSelector{By: "rule:admin", Labels: "form=server"}, false},
		{"names glob", NodeSelector{Names: []string{"pi", "lap*"}}, true},
		{"names miss", NodeSelector{Names: []string{"pi"}}, false},
		{"keys exact", NodeSelector{Keys: []string{"ed25519:x", k1}}, true},
		{"keys miss", NodeSelector{Keys: []string{"ed25519:x"}}, false},
		{"platform glob", NodeSelector{Platform: "linux/*"}, true},
		{"platform exact", NodeSelector{Platform: "linux/arm64"}, false},
		{"AND all", NodeSelector{Labels: "form=server", Endorsed: "member", Names: []string{"laptop"}, Platform: "linux/*", Keys: []string{k1}}, true},
		{"AND one fails", NodeSelector{Labels: "form=server", Endorsed: "member", Names: []string{"pi"}}, false},
	}
	for _, c := range cases {
		if got := c.sel.Matches(n); got != c.want {
			t.Errorf("%s: got %v", c.name, got)
		}
	}
	list := NodeSelectors{{Names: []string{"pi"}}, {Labels: "site=home"}}
	if !list.Matches(n) {
		t.Error("list should OR")
	}
	if (NodeSelectors{{Names: []string{"pi"}}}).Matches(n) || (NodeSelectors{}).Matches(n) {
		t.Error("list should not match")
	}
}

func TestNodeSelectorDecode(t *testing.T) {
	good := []struct {
		name, in string
		want     NodeSelector
	}{
		{"string", `form=server`, NodeSelector{Labels: "form=server"}},
		{"star", `"*"`, Everything()},
		{"map", "labels: form=server\nendorsed: label:a=b\nby: rule:admin\nnames: [a, b*]\nkeys: [" + k1 + "]\nplatform: linux/*\n",
			NodeSelector{Labels: "form=server", Endorsed: "label:a=b", By: "rule:admin", Names: []string{"a", "b*"}, Keys: []string{k1}, Platform: "linux/*"}},
		{"map by key", "endorsed: label:a=b\nby: " + k1, NodeSelector{Endorsed: "label:a=b", By: k1}},
		{"flow", `{names: [pi]}`, NodeSelector{Names: []string{"pi"}}},
	}
	for _, c := range good {
		var y NodeSelector
		if err := yaml.Unmarshal([]byte(c.in), &y); err != nil {
			t.Errorf("yaml %s: %v", c.name, err)
		} else if !reflect.DeepEqual(y, c.want) {
			t.Errorf("yaml %s: got %+v", c.name, y)
		}
		// Same document as JSON.
		var raw any
		if err := yaml.Unmarshal([]byte(c.in), &raw); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(raw)
		var j NodeSelector
		if err := json.Unmarshal(b, &j); err != nil {
			t.Errorf("json %s: %v", c.name, err)
		} else if !reflect.DeepEqual(j, c.want) {
			t.Errorf("json %s: got %+v", c.name, j)
		}
	}
	bad := []struct{ name, yml, js string }{
		{"unknown field", "labels: a=b\nbogus: 1", `{"labels":"a=b","bogus":1}`},
		{"empty string", `""`, `""`},
		{"empty map", `{}`, `{}`},
		{"bad labels", `"a b"`, `"a b"`},
		{"by without endorsed", "by: self", `{"by":"self"}`},
		{"bad by", "endorsed: label:x=y\nby: bob", `{"endorsed":"label:x=y","by":"bob"}`},
		{"by manager is gone", "endorsed: label:x=y\nby: manager", `{"endorsed":"label:x=y","by":"manager"}`},
		{"by on member", "endorsed: member\nby: self", `{"endorsed":"member","by":"self"}`},
		{"bad rule name", "endorsed: label:x=y\nby: rule:Bad", `{"endorsed":"label:x=y","by":"rule:Bad"}`},
		{"key with star", "keys: [ed25519:a*]", `{"keys":["ed25519:a*"]}`},
		{"key without prefix", "keys: [abc]", `{"keys":["abc"]}`},
		{"bad glob", "names: ['[']", `{"names":["["]}`},
		{"list", "[a, b]", `["a","b"]`},
		{"number type", "names: 3", `{"names":3}`},
	}
	for _, c := range bad {
		var y NodeSelector
		if err := yaml.Unmarshal([]byte(c.yml), &y); err == nil {
			t.Errorf("yaml %s accepted: %+v", c.name, y)
		}
		var j NodeSelector
		if err := json.Unmarshal([]byte(c.js), &j); err == nil {
			t.Errorf("json %s accepted: %+v", c.name, j)
		}
	}
	if err := yaml.Unmarshal([]byte("labels: a=b\nbogus: 1"), new(NodeSelector)); err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Errorf("unknown field error should name the field: %v", err)
	}
}

func TestNodeSelectorInStruct(t *testing.T) {
	type doc struct {
		Nodes NodeSelectors `yaml:"nodes" json:"nodes"`
		One   NodeSelector  `yaml:"one" json:"one"`
	}
	var d doc
	src := "nodes:\n  - form=server\n  - endorsed: member\n  - '*'\none: site=home\n"
	if err := yaml.Unmarshal([]byte(src), &d); err != nil {
		t.Fatal(err)
	}
	if len(d.Nodes) != 3 || d.Nodes[0].Labels != "form=server" || d.Nodes[1].Endorsed != "member" || !d.Nodes[2].IsEverything() || d.One.Labels != "site=home" {
		t.Errorf("got %+v", d)
	}
	if err := d.Nodes.Validate(); err != nil {
		t.Error(err)
	}
}

func TestNodeSelectorMarshal(t *testing.T) {
	for _, s := range []NodeSelector{
		Everything(), {Labels: "a=b"},
		{Labels: "a=b", Endorsed: "label:a=b", By: "rule:admin", Names: []string{"x"}, Keys: []string{k1}, Platform: "linux/*"},
	} {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		var j NodeSelector
		if err := json.Unmarshal(b, &j); err != nil || !reflect.DeepEqual(j, s) {
			t.Errorf("json round trip %s: %v %+v", b, err, j)
		}
		y, err := yaml.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		var yy NodeSelector
		if err := yaml.Unmarshal(y, &yy); err != nil || !reflect.DeepEqual(yy, s) {
			t.Errorf("yaml round trip %s: %v %+v", y, err, yy)
		}
	}
	b, _ := json.Marshal(NodeSelector{Labels: "a=b"})
	if string(b) != `"a=b"` {
		t.Errorf("shorthand: %s", b)
	}
}

func TestNodeValidate(t *testing.T) {
	if err := (NodeSelector{}).Validate(); err == nil {
		t.Error("empty should fail")
	}
	if err := (NodeSelector{all: true, Labels: "a=b"}).Validate(); err == nil {
		t.Error("star with fields should fail")
	}
	if err := Everything().Validate(); err != nil {
		t.Error(err)
	}
	if err := (NodeSelectors{{Labels: "a=b"}, {}}).Validate(); err == nil {
		t.Error("list with empty should fail")
	}
}

// recordingNode records the by argument HasClaim receives.
type recordingNode struct {
	fakeNode
	got *[]string
}

func (r recordingNode) HasClaim(pattern, by string) bool {
	*r.got = append(*r.got, pattern+"|"+by)
	return true
}

func TestHasClaimEmptyByForNonLabel(t *testing.T) {
	var got []string
	n := recordingNode{fakeNode: laptop(), got: &got}
	NodeSelector{Endorsed: "member"}.Matches(n)
	NodeSelector{Endorsed: "label:a=b"}.Matches(n)
	NodeSelector{Endorsed: "label:a=b", By: "rule:x"}.Matches(n)
	want := []string{"member|", "label:a=b|self", "label:a=b|rule:x"}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("got %v", got)
	}
}
