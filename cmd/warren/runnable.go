package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// runnables are the resources a runtime verb (logs, stop, start) acts on,
// by name.
func runnables(v verb) []resource {
	var out []resource
	for _, r := range resources() {
		if r.Runnable != nil && r.supports(v) {
			out = append(out, r)
		}
	}
	return out
}

// resolveRunnable finds what a runtime verb's argument names: "kind/name"
// names the kind, a bare name is looked for in every resource the verb
// applies to. One match is acted on, several are refused with their
// kind/name, none is an error. With only one such resource a bare name needs
// no look: the node answers for it.
func resolveRunnable(c *client, arg, node string, v verb) (object.Runnable, string, error) {
	if w, name, ok := splitKindName(arg); ok {
		r, err := resourceFor(w, v)
		if err != nil {
			return object.Runnable{}, "", err
		}
		if name == "" {
			return object.Runnable{}, "", fmt.Errorf("%q is kind/name: give a name", arg)
		}
		return *r.Runnable, name, nil
	}
	rs := runnables(v)
	if len(rs) == 0 {
		return object.Runnable{}, "", fmt.Errorf("nothing supports %s", v)
	}
	if len(rs) == 1 {
		return *rs[0].Runnable, arg, nil
	}
	var found []resource
	for _, r := range rs {
		res, err := fetchObjects(context.Background(), c, r.Name, arg, node)
		if err != nil {
			return object.Runnable{}, "", err
		}
		if len(res.Objects) > 0 {
			found = append(found, r)
		}
	}
	switch len(found) {
	case 0:
		return object.Runnable{}, "", fmt.Errorf("no runnable object is named %q", arg)
	case 1:
		return *found[0].Runnable, arg, nil
	}
	var names []string
	for _, r := range found {
		names = append(names, r.kindWord()+"/"+arg)
	}
	return object.Runnable{}, "", fmt.Errorf("%q names several runnable objects, say which: %s", arg, strings.Join(names, ", "))
}

// firstRunnable is what logs reaches with no name: the first resource that
// has logs, by name.
func firstRunnable() object.Runnable {
	if rs := runnables(verbLogs); len(rs) > 0 {
		return *rs[0].Runnable
	}
	return object.Runnable{}
}

// logsReachable is whether a runnable's logs can be read from here (no node
// given) or from another node.
func logsReachable(r object.Runnable, node string) error {
	if (node != "" && r.LogsRemote == "") || (node == "" && r.LogsLocal == "") {
		return errors.New("this has no logs here")
	}
	return nil
}
