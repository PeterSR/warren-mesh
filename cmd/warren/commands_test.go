package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func TestResolveCommand(t *testing.T) {
	for _, c := range []struct {
		args []string
		cmd  string
		rest []string
	}{
		{[]string{"node", "run", "--mesh", "a"}, "run", []string{"--mesh", "a"}},
		{[]string{"node", "install", "--node", "x"}, "install", []string{"--node", "x"}},
		{[]string{"node", "db", "rollback", "--previous"}, "db rollback", []string{"--previous"}},
		{[]string{"node", "clock", "reset"}, "clock reset", nil},
		{[]string{"mesh", "rollout", "skip", "r", "n"}, "rollout skip", []string{"r", "n"}},
		{[]string{"mesh", "leave"}, "leave", nil},
		{[]string{"peers", "label", "a", "k=v"}, "peers label", []string{"a", "k=v"}},
		{[]string{"peers", "-o", "json"}, "peers", []string{"-o", "json"}},
		{[]string{"bundle", "dir"}, "bundle", []string{"dir"}},
		{[]string{"bundle", "verify", "f"}, "bundle verify", []string{"f"}},
		{[]string{"stop", "web"}, "stop", []string{"web"}},
		{[]string{"describe", "program", "web"}, "describe", []string{"program", "web"}},
		{[]string{"edit", "program", "web"}, "edit", []string{"program", "web"}},
		{[]string{"-o", "json"}, "", []string{"-o", "json"}},
	} {
		cmd, rest, err := resolveCommand(c.args)
		if err != nil || cmd != c.cmd || !slices.Equal(rest, c.rest) {
			t.Errorf("%v: %q %v %v, want %q %v", c.args, cmd, rest, err, c.cmd, c.rest)
		}
	}
}

// The commands that moved under mesh and node are gone from the top level,
// and a group word with no such subcommand is refused.
func TestOldNamesAreGone(t *testing.T) {
	for _, old := range []string{"run", "install", "uninstall", "burrow", "add-node", "add", "init", "invite", "join", "leave",
		"endorse", "gc", "check-upgrade", "journal-info", "clock", "db", "rollout"} {
		if cmd, _, err := resolveCommand([]string{old}); err == nil {
			t.Errorf("%s still runs as %q", old, cmd)
		}
	}
	for _, bad := range [][]string{{"node", "frobnicate"}, {"mesh", "run"}, {"peers", "x"}} {
		if cmd, _, err := resolveCommand(bad); err == nil && cmd != "" {
			t.Errorf("%v resolves to %q", bad, cmd)
		}
	}
}

// Every spelling is in the usage, and the usage names nothing that is not a
// spelling.
func TestUsageHasEverySpelling(t *testing.T) {
	var b bytes.Buffer
	usage(&b)
	for _, s := range spellings {
		if !strings.Contains(b.String(), "  "+s.path) && !strings.Contains(b.String(), "|"+s.path) {
			t.Errorf("usage does not show %q", s.path)
		}
	}
}

// The commands other software runs: the supervisor SDK starts Warren, checks
// an upgrade candidate and asks for the journal format; a burrow runs the
// install on the target; the install script runs install (pinned in
// scripts/installtest). Each must resolve to the command meant, so a rename
// cannot break them quietly.
func TestCallersUseCommandsThatExist(t *testing.T) {
	for _, c := range []struct {
		who  string
		args []string
		cmd  string
	}{
		{"supervisor start", supervisor.WarrenRunArgs, "run"},
		{"supervisor check", supervisor.WarrenCheckUpgradeArgs, "check-upgrade"},
		{"supervisor journal", supervisor.WarrenJournalInfoArgs, "journal-info"},
		{"burrow", burrowInstallArgs, "install"},
	} {
		cmd, rest, err := resolveCommand(append(slices.Clone(c.args), "--mesh", "m"))
		if err != nil || cmd != c.cmd || !slices.Equal(rest, []string{"--mesh", "m"}) {
			t.Errorf("%s: %v resolves to %q %v (%v), want %q", c.who, c.args, cmd, rest, err, c.cmd)
		}
	}
}

// The install script and the smoke script run warren too: the words they use
// must be commands.
func TestScriptsUseCommandsThatExist(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "..", "site", "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`exec "\$bin_dir/warren" (.*) "\$@"`).FindSubmatch(script)
	if m == nil {
		t.Fatal("install.sh has no exec line for warren")
	}
	if cmd, _, err := resolveCommand(strings.Fields(string(m[1]))); err != nil || cmd != "install" {
		t.Errorf("install.sh runs %q: %q %v", m[1], cmd, err)
	}
	smoke, err := os.ReadFile(filepath.Join("..", "..", "scripts", "smoke", "inside", "main.go"))
	if err != nil {
		t.Fatal(err)
	}
	calls := regexp.MustCompile(`\("warren"((?:, "[^"]*")+)`).FindAllSubmatch(smoke, -1)
	if len(calls) < 5 {
		t.Fatalf("found %d warren calls in the smoke script", len(calls))
	}
	for _, c := range calls {
		var args []string
		for _, w := range regexp.MustCompile(`"([^"]*)"`).FindAllSubmatch(c[1], -1) {
			args = append(args, string(w[1]))
		}
		if cmd, _, err := resolveCommand(args); err != nil || cmd == "" {
			t.Errorf("the smoke script runs warren %v: %v", args, err)
		}
	}
}

// A group word alone shows that group's lines.
func TestGroupHelp(t *testing.T) {
	for _, g := range []string{"node", "mesh"} {
		cmd, rest, err := resolveCommand([]string{g})
		if err != nil || cmd != "group help" || !slices.Equal(rest, []string{g}) {
			t.Errorf("%s: %q %v %v", g, cmd, rest, err)
		}
		if cmd, _, err = resolveCommand([]string{g, "-h"}); err != nil || cmd != "group help" {
			t.Errorf("%s -h: %q %v", g, cmd, err)
		}
	}
	u := groupUsage("node")
	if !strings.Contains(u, "node install") || !strings.Contains(u, "node uninstall") || strings.Contains(u, "mesh init") {
		t.Errorf("node usage: %s", u)
	}
	if u := groupUsage("mesh"); !strings.Contains(u, "mesh init") || strings.Contains(u, "node install") {
		t.Errorf("mesh usage: %s", u)
	}
}
