package main

import (
	"fmt"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// runnableKinds is what the runtime verbs (logs, stop, start) act on. A
// variable so a test can add a second one.
var runnableKinds = object.RunnableKinds

// resolveRunnable finds what a runtime verb's argument names: "kind/name"
// names the kind, a bare name is looked for in every runnable kind. One
// match is acted on, several are refused with their kind/name, none is an
// error. With only one runnable kind a bare name needs no look: the node
// answers for it, as it did before there could be several.
func resolveRunnable(c *client, arg, node string) (object.Runnable, string, error) {
	kinds := runnableKinds()
	if w, name, ok := strings.Cut(arg, "/"); ok {
		kind, found := object.ResolveKind(w)
		if !found {
			return object.Runnable{}, "", fmt.Errorf("%q is not a kind", w)
		}
		r, ok := kinds[kind]
		if !ok || name == "" {
			return object.Runnable{}, "", fmt.Errorf("%s is not something that runs: it has no logs, stop or start", kind)
		}
		return r, name, nil
	}
	names := make([]string, 0, len(kinds))
	for k := range kinds {
		names = append(names, k)
	}
	slices.Sort(names)
	if len(names) == 1 {
		return kinds[names[0]], arg, nil
	}
	var found []string
	for _, k := range names {
		res, err := fetchObjects(c, k, arg, node)
		if err != nil {
			return object.Runnable{}, "", err
		}
		if len(res.Objects) > 0 {
			found = append(found, k)
		}
	}
	switch len(found) {
	case 0:
		return object.Runnable{}, "", fmt.Errorf("no runnable object is named %q", arg)
	case 1:
		return kinds[found[0]], arg, nil
	}
	for i, k := range found {
		found[i] = strings.ToLower(k) + "/" + arg
	}
	return object.Runnable{}, "", fmt.Errorf("%q names several runnable objects, say which: %s", arg, strings.Join(found, ", "))
}

// firstRunnable is the runnable kind first by name, for what the runtime
// verbs do with no name.
func firstRunnable() object.Runnable {
	kinds := runnableKinds()
	names := make([]string, 0, len(kinds))
	for k := range kinds {
		names = append(names, k)
	}
	slices.Sort(names)
	if len(names) == 0 {
		return object.Runnable{}
	}
	return kinds[names[0]]
}
