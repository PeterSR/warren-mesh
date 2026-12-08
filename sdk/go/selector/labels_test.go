package selector

import (
	"strings"
	"testing"
)

func TestLabels(t *testing.T) {
	l := map[string]string{"app": "notes", "env": "prod", "team": "a"}
	cases := []struct {
		sel  string
		want bool
	}{
		{"", true},
		{"app=notes", true},
		{"app==notes", true},
		{"app=relay", false},
		{"app!=relay", true},
		{"app!=notes", false},
		{"missing!=x", true},
		{"app in (notes,relay)", true},
		{"app in (relay, other)", false},
		{"app notin (relay)", true},
		{"app notin (notes)", false},
		{"missing notin (notes)", true},
		{"app", true},
		{"missing", false},
		{"!missing", true},
		{"!app", false},
		{"app=notes,env=prod", true},
		{"app=notes,env=test", false},
		{"app in (notes,x),env!=test,!gone,team", true},
		{" app = notes , env = prod ", true},
		{"app=", false},
		{"missing=", false},
	}
	for _, c := range cases {
		s, err := ParseLabels(c.sel)
		if err != nil {
			t.Errorf("%q: %v", c.sel, err)
			continue
		}
		if got := s.Matches(l); got != c.want {
			t.Errorf("%q: got %v want %v", c.sel, got, c.want)
		}
	}
	for _, bad := range []string{"app in notes", "app in ()", "a=b,", ",a", "app in (a", "a)", "a b", "a=b=c", "!", "a notin", "app in (a b)"} {
		if _, err := ParseLabels(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestLabelsString(t *testing.T) {
	for _, in := range []string{"", "a=b", "a!=b", "a in (x,y)", "a notin (x)", "a", "!a", "a=,b", "a=b,c in (d,e),!f"} {
		s, err := ParseLabels(in)
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		got := s.String()
		if got != in {
			t.Errorf("%q rendered as %q", in, got)
		}
		again, err := ParseLabels(got)
		if err != nil || again.String() != got {
			t.Errorf("%q did not round trip: %v", in, err)
		}
	}
	s, _ := ParseLabels(" a == b , c in ( d , e ) ")
	if s.String() != "a=b,c in (d,e)" {
		t.Errorf("canonical form: %q", s.String())
	}
}

func TestIsLabel(t *testing.T) {
	for s, want := range map[string]bool{"server": true, "a-b_c9": true, "9": true, "": false, "-a": false, "A": false, "a.b": false,
		strings.Repeat("a", 63): true, strings.Repeat("a", 64): false} {
		if IsLabel(s) != want {
			t.Errorf("IsLabel(%q) = %v", s, !want)
		}
	}
}
