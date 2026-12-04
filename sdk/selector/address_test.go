package selector

import "testing"

const k1 = "ed25519:AbC-_123=="

func TestParseAddress(t *testing.T) {
	good := []struct{ in, svc, node, link string }{
		{"notes@laptop", "notes", "laptop", ""},
		{"*@*", "*", "*", ""},
		{"notes-*@pi", "notes-*", "pi", ""},
		{"-@researcher.server", "-", "researcher.server", ""},
		{"*@*.*", "*", "*.*", ""},
		{"notes@" + k1, "notes", k1, ""},
		{"notes@laptop[tcp]", "notes", "laptop", "tcp"},
		{"a*@*.server[lan-1]", "a*", "*.server", "lan-1"},
		{"notes@ed25519:Ab*", "notes", "ed25519:Ab*", ""},
	}
	for _, c := range good {
		a, err := ParseAddress(c.in)
		if err != nil {
			t.Errorf("%q: %v", c.in, err)
			continue
		}
		if a.Service != c.svc || a.Node != c.node || a.Link != c.link {
			t.Errorf("%q: got %+v", c.in, a)
		}
		if a.String() != c.in {
			t.Errorf("%q rendered as %q", c.in, a.String())
		}
	}
	for _, bad := range []string{"", "notes", "@laptop", "notes@", "Notes@laptop", "notes@Laptop", "notes@laptop[", "notes@laptop]", "notes@laptop[]",
		"notes@laptop[a[b]]", "notes@pi~", "notes@pi~2", "notes@*~2", "notes@a.b.c", "notes@.server", "notes@x.", "--@x", "notes@ed25519:", "notes@ed25519:a b", "notes@lap[top", "am[r@laptop", "a/b@laptop", "notes@a/b", "notes@laptop[x@y]"} {
		if _, err := ParseAddress(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestAddressMatches(t *testing.T) {
	cases := []struct {
		addr           string
		svc, name, key string
		want           bool
	}{
		{"notes@laptop", "notes", "laptop", k1, true},
		{"notes@laptop", "notes", "pi", k1, false},
		{"notes@laptop", "other", "laptop", k1, false},
		{"*@laptop", "anything", "laptop", k1, true},
		{"notes@*", "notes", "pi", k1, true},
		{"no*@*", "notes", "pi", k1, true},
		{"no*@*", "xmr", "pi", k1, false},
		{"notes@" + k1, "notes", "laptop", k1, true},
		{"notes@" + k1, "notes", "laptop", "ed25519:other", false},
		{"notes@ed25519:AbC*", "notes", "laptop", k1, true},
		{"notes@pi*", "notes", "pi2", k1, true},
		{"notes@laptop[tcp]", "notes", "laptop", k1, true},
		{"notes@*.server", "notes", "server", k1, false},
		{"notes@x.server", "notes", "server", k1, false},
		{"*@*.*", "notes", "server", k1, false},
		{"notes@*", "notes", "a/b", "", false},
		{"notes@*", "notes", "", "", true},
		{"notes@" + k1, "notes", "laptop", "", false},
	}
	for _, c := range cases {
		a, err := ParseAddress(c.addr)
		if err != nil {
			t.Fatalf("%q: %v", c.addr, err)
		}
		if got := a.Matches(c.svc, c.name, c.key); got != c.want {
			t.Errorf("%q vs %s/%s/%s: got %v", c.addr, c.svc, c.name, c.key, got)
		}
	}
}

func TestClaimMatches(t *testing.T) {
	cases := []struct {
		p, c string
		want bool
	}{
		{"member", "member", true},
		{"member", "members", false},
		{"*", "anything", true},
		{"*", "", true},
		{"label:*", "label:site=home", true},
		{"label:site=*", "label:site=home", true},
		{"label:site=*", "label:env=prod", false},
		{"label:*=home", "label:site=home", true},
		{"label:*=home", "label:site=away", false},
		{"ServiceName:*", "ServiceName:7Qk2abc", true},
		{"ServiceName:7Qk2*", "ServiceName:7Qk2abc", true},
		{"ServiceName:7Qk2*", "ServiceName:9Zzz", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "abc", true},
		{"a*b*c", "acb", false},
		{"a*b", "ab", true},
		{"a*a", "a", false},
		{"*x*", "x", true},
		{"operator", "Operator", false},
		{"label:a/b*", "label:a/b/c", true},
	}
	for _, c := range cases {
		if got := ClaimMatches(c.p, c.c); got != c.want {
			t.Errorf("ClaimMatches(%q,%q)=%v", c.p, c.c, got)
		}
	}
}
