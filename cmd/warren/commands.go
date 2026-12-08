package main

import (
	"bytes"
	"fmt"
	"strings"
)

// The command table maps what is typed to the command the switch in main
// handles. A command has a canonical name (the one the handler and the
// output views know) and the words that spell it.

type spelling struct {
	path   string // the words typed, e.g. "mesh init"
	canon  string // the command the handler runs
	noArgs bool   // a word after it is a mistake, not an argument
}

var spellings = []spelling{
	{path: "node run", canon: "run", noArgs: true},
	{path: "node install", canon: "install"},
	{path: "node burrow", canon: "burrow"},
	{path: "node db rollback", canon: "db rollback"},
	{path: "node check-upgrade", canon: "check-upgrade"},
	{path: "node journal-info", canon: "journal-info"},
	{path: "mesh init", canon: "init"},
	{path: "mesh invite", canon: "invite"},
	{path: "mesh join", canon: "join"},
	{path: "status", canon: "status"},
	{path: "members", canon: "members"},
	{path: "peers", canon: "peers", noArgs: true},
	{path: "peers label", canon: "peers label"},
	{path: "mesh endorse", canon: "endorse"},
	{path: "apply", canon: "apply"},
	{path: "node add", canon: "add"},
	{path: "get", canon: "get"},
	{path: "describe", canon: "describe"},
	{path: "api-resources", canon: "api-resources", noArgs: true},
	{path: "edit", canon: "edit"},
	{path: "delete", canon: "delete"},
	{path: "node gc", canon: "gc"},
	{path: "bundle", canon: "bundle"},
	{path: "bundle verify", canon: "bundle verify"},
	{path: "artifact add", canon: "artifact add"},
	{path: "preset keygen", canon: "preset keygen"},
	{path: "preset build", canon: "preset build"},
	{path: "preset verify", canon: "preset verify"},
	{path: "preset keys", canon: "preset keys"},
	{path: "stop", canon: "stop"},
	{path: "start", canon: "start"},
	{path: "mesh rollout skip", canon: "rollout skip"},
	{path: "secret create", canon: "secret create"},
	{path: "secret reveal", canon: "secret reveal"},
	{path: "node uninstall", canon: "uninstall"},
	{path: "logs", canon: "logs"},
	{path: "mesh leave", canon: "leave"},
	{path: "node clock reset", canon: "clock reset"},
	{path: "version", canon: "version"},
}

// takesNoArgs is whether a command takes no word after its flags.
func takesNoArgs(canon string) bool {
	for _, s := range spellings {
		if s.canon == canon && s.noArgs {
			return true
		}
	}
	return false
}

// checkNoArgs refuses words left over after the flags for a command that
// takes none, whatever came between the command and the word.
func checkNoArgs(canon string, pos []string) error {
	if takesNoArgs(canon) && len(pos) != 0 {
		return fmt.Errorf("%s takes no argument", canon)
	}
	return nil
}

// resolveCommand reads the command off args (its leading words) and returns
// the canonical command and the arguments after it. An unknown command, or
// a subcommand a group does not have, is an error. With no command word
// (only flags) the command is empty, which is the usage.
func resolveCommand(args []string) (cmd string, rest []string, err error) {
	var words []string
	for _, a := range args {
		if strings.HasPrefix(a, "-") {
			break
		}
		words = append(words, a)
		if len(words) == 3 {
			break
		}
	}
	for n := len(words); n > 0; n-- {
		path := strings.Join(words[:n], " ")
		for _, s := range spellings {
			if s.path != path {
				continue
			}
			if s.noArgs && len(args) > n && !strings.HasPrefix(args[n], "-") {
				return "", nil, fmt.Errorf("unknown command %q", path+" "+args[n])
			}
			return s.canon, args[n:], nil
		}
	}
	if len(words) == 0 {
		return "", args, nil
	}
	if groups[words[0]] && len(words) == 1 {
		return "group help", []string{words[0]}, nil
	}
	if groups[words[0]] && len(words) > 1 {
		return "", nil, fmt.Errorf("unknown command %q (see warren help)", words[0]+" "+words[1])
	}
	return "", nil, fmt.Errorf("unknown command %q (see warren help)", words[0])
}

// groups are the first words that only name a group of commands.
var groups = map[string]bool{"mesh": true, "node": true, "secret": true, "preset": true, "artifact": true}

// groupUsage is the lines of the usage that belong to a group word: its
// commands and their continuation lines.
func groupUsage(group string) string {
	var b bytes.Buffer
	usage(&b)
	var out []string
	in := false
	for _, l := range strings.Split(b.String(), "\n") {
		switch {
		case strings.HasPrefix(l, "  "+group+" "):
			in = true
		case strings.HasPrefix(l, "   ") && in:
		default:
			in = false
		}
		if in {
			out = append(out, l)
		}
	}
	return "usage: warren " + group + " <command> [flags]\n\n" + strings.Join(out, "\n") + "\n"
}
