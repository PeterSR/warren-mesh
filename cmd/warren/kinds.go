package main

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Words get and describe take for something that is not an object kind: a
// view of the mesh's members or of the peers this node sees. They are
// read-only; apply, edit and delete refuse them.
const (
	pseudoPeers   = "peers"
	pseudoMembers = "members"
)

// pseudoKind resolves a word to one of the read-only views.
func pseudoKind(word string) (string, bool) {
	switch strings.ToLower(word) {
	case "peers", "peer":
		return pseudoPeers, true
	case "members", "member":
		return pseudoMembers, true
	}
	return "", false
}

// resolveWord resolves what a command line names to a kind, case, plural,
// short name and all; it fails for a word that names none.
func resolveWord(word string) (string, error) {
	if kind, ok := object.ResolveKind(word); ok {
		return kind, nil
	}
	if _, ok := pseudoKind(word); ok {
		return "", fmt.Errorf("%s is a read-only view, not a kind of object", word)
	}
	return "", fmt.Errorf("%q is not a kind (see warren get with no kind for what the node holds)", word)
}

// fetchObjects lists the objects of a kind (and name) the node holds.
func fetchObjects(c *client, kind, name, node string) (objectsResponse, error) {
	q := url.Values{"kind": {kind}}
	if name != "" {
		q.Set("name", name)
	}
	if node != "" {
		q.Set("node", node)
	}
	var res objectsResponse
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	if err := c.call(ctx, "GET", "/v1/control/objects?"+q.Encode(), nil, &res); err != nil {
		return res, explain(err)
	}
	return res, nil
}
