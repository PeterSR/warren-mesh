package termsafe

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestClean(t *testing.T) {
	in := "a\x1b[2J\x1b[31mfake\u202e\u0085\u009b\tb\nc\r\x00\xff"
	if got, want := Clean(in), "a[2J[31mfake\tb\nc"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestLineKeepsRemoteTextOnOneLine(t *testing.T) {
	in := "a\x1b[2J\u202eb\r\nfake: ok x\u0085y\vz\fw\tt\x00\xff"
	got := Line(in)
	if want := "a[2Jb  fake: ok x y z w t"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if strings.ContainsAny(got, "\n\r\t") {
		t.Fatalf("a line break survived: %q", got)
	}
}

func TestEscapeJSONKeepsTheValue(t *testing.T) {
	in := map[string]string{"k": "a\u009bb\u202ec\U000e0001dæ", "n": "line\nbreak"}
	raw, _ := json.MarshalIndent(in, "", "  ")
	got := EscapeJSON(string(raw))
	for _, r := range got {
		if r != '\n' && !Printable(r) {
			t.Fatalf("%U survived in %q", r, got)
		}
	}
	var back map[string]string
	if err := json.Unmarshal([]byte(got), &back); err != nil || !reflect.DeepEqual(back, in) {
		t.Fatalf("escaped JSON changed the value: %v %v", back, err)
	}
}
