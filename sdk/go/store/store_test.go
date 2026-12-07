package store

import "testing"

func TestFilterQuery(t *testing.T) {
	for _, c := range []struct {
		f     Filter
		since string
		want  string
	}{
		{Filter{}, "", ""},
		{Filter{Kind: "Status", Names: []string{"a", "b c"}}, "v", "?kind=Status&name=a&name=b+c&since=v"},
	} {
		if got := c.f.query(c.since); got != c.want {
			t.Errorf("%+v: %q, want %q", c.f, got, c.want)
		}
	}
}
