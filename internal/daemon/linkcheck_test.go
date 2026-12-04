package daemon

import "testing"

func TestSameLinkConfigForms(t *testing.T) {
	for _, c := range []struct {
		a, b string
		same bool
	}{
		{"", "{}", true}, {"null", "{}", true}, {"", "null", true},
		{`{"a":1,"b":2}`, `{ "b":2, "a":1 }`, true},
		{`{"a":1}`, `{"a":2}`, false}, {`{"a":1}`, "", false},
	} {
		if got := sameLinkConfig([]byte(c.a), []byte(c.b)); got != c.same {
			t.Errorf("%q vs %q: %v", c.a, c.b, got)
		}
	}
}
