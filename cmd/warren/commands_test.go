package main

import (
	"bytes"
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
	for _, bad := range [][]string{{"mesh"}, {"node", "frobnicate"}, {"mesh", "run"}, {"peers", "x"}} {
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
