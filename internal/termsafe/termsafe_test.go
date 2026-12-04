package termsafe

import "testing"

func TestClean(t *testing.T) {
	in := "a\x1b[2J\x1b[31mfake\u202e\u0085\u009b\tb\nc\r\x00\xff"
	if got, want := Clean(in), "a[2J[31mfake\tb\nc"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
