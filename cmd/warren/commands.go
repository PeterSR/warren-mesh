package main

import (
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
	{path: "run", canon: "run"},
	{path: "install", canon: "install"},
	{path: "burrow", canon: "burrow"},
	{path: "db rollback", canon: "db rollback"},
	{path: "check-upgrade", canon: "check-upgrade"},
	{path: "journal-info", canon: "journal-info"},
	{path: "init", canon: "init"},
	{path: "invite", canon: "invite"},
	{path: "join", canon: "join"},
	{path: "status", canon: "status"},
	{path: "members", canon: "members"},
	{path: "peers", canon: "peers", noArgs: true},
	{path: "peers label", canon: "peers label"},
	{path: "endorse", canon: "endorse"},
	{path: "apply", canon: "apply"},
	{path: "add", canon: "add"},
	{path: "get", canon: "get"},
	{path: "delete", canon: "delete"},
	{path: "gc", canon: "gc"},
	{path: "bundle", canon: "bundle"},
	{path: "bundle verify", canon: "bundle verify"},
	{path: "artifact add", canon: "artifact add"},
	{path: "preset keygen", canon: "preset keygen"},
	{path: "preset build", canon: "preset build"},
	{path: "preset verify", canon: "preset verify"},
	{path: "preset keys", canon: "preset keys"},
	{path: "stop", canon: "stop"},
	{path: "start", canon: "start"},
	{path: "rollout skip", canon: "rollout skip"},
	{path: "secret create", canon: "secret create"},
	{path: "secret reveal", canon: "secret reveal"},
	{path: "uninstall", canon: "uninstall"},
	{path: "logs", canon: "logs"},
	{path: "leave", canon: "leave"},
	{path: "clock reset", canon: "clock reset"},
	{path: "version", canon: "version"},
}

// resolveCommand reads the command off args (its leading words) and returns
// the canonical command and the arguments after it. An unknown subcommand of
// a group is an error. An unknown first word is returned as it is, for the
// switch to refuse with the usage.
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
	if groups[words[0]] {
		return "", nil, fmt.Errorf("unknown command %q (see warren help)", strings.Join(words[:min(len(words), 2)], " "))
	}
	return words[0], args[1:], nil
}

// groups are the first words that only name a group of commands.
var groups = map[string]bool{"db": true, "clock": true, "rollout": true, "secret": true, "preset": true, "artifact": true}
