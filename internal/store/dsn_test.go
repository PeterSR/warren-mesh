package store

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileURIForWindowsPaths(t *testing.T) {
	cases := []struct {
		path string
		win  bool
		want string
	}{
		{`C:\Users\me\state\warren.db`, true, "file:///C:/Users/me/state/warren.db"},
		{`C:/a b/x.db`, true, "file:///C:/a%20b/x.db"},
		{`\\host\share\dir\x.db`, true, "file://host/share/dir/x.db"},
		{`D:\x?y\z.db`, true, "file:///D:/x%3Fy/z.db"},
		{"/var/lib/warren/x.db", false, "file:///var/lib/warren/x.db"},
		{"/var/a b/x#y.db", false, "file:///var/a%20b/x%23y.db"},
	}
	for _, c := range cases {
		if got := fileURI(c.path, c.win); got != c.want {
			t.Errorf("fileURI(%q) = %q, want %q", c.path, got, c.want)
		}
		if strings.Contains(fileURI(c.path, c.win), "file://C:") {
			t.Errorf("volume used as URI authority: %q", c.path)
		}
	}
}

func TestDSNFor(t *testing.T) {
	// A plain path stays verbatim (the driver strips the query itself).
	if got := dsnFor(`C:\state\mesh\warren.db`, "q=1", true); got != `C:\state\mesh\warren.db?q=1` {
		t.Errorf("windows plain: %q", got)
	}
	// A path with a question mark cannot be plain.
	if got := dsnFor(`/a/b?c/x.db`, "q=1", false); got != "file:///a/b%3Fc/x.db?q=1" {
		t.Errorf("question mark: %q", got)
	}
	if got := dsnFor(`C:\a?b\x.db`, "q=1", true); got != "file:///C:/a%3Fb/x.db?q=1" {
		t.Errorf("windows question mark: %q", got)
	}
	if !strings.HasSuffix(mainDSN("/x/warren.db"), "_txlock=immediate") || !strings.Contains(mainDSN("/x"), "fullfsync(1)") {
		t.Error("main DSN lost its pragmas")
	}
	if got := peekDSN("/x/s.db"); got != "/x/s.db?_pragma=query_only(1)" {
		t.Errorf("peek: %q", got)
	}
}

// The real driver opens a state directory whose name needs escaping.
func TestOpenInAwkwardDirectory(t *testing.T) {
	for _, name := range []string{"a b", "q#hash", "what?"} {
		e := newEnv(t)
		e.dir = filepath.Join(t.TempDir(), name)
		s := e.open()
		fill(t, e, s, "a")
		sn, err := s.Snapshot() // peekDB reads it back
		if err != nil || sn.Applied == 0 {
			t.Fatalf("%q: %v %+v", name, err, sn)
		}
		s.Close()
		if _, err := os.Stat(e.dir + "/warren.db"); err != nil {
			t.Fatalf("%q: the database is not where expected: %v", name, err)
		}
		e.opts.Restore = sn.ID
		e.open().Close()
	}
}
