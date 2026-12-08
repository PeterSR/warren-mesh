package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Burrow sends each --link-config section to the target as a file and as an
// installer argument, in the order of the Link names, and refuses a Link the
// target's preset lacks.
func TestBurrowPassesLinkConfigsThrough(t *testing.T) {
	link := func(name string) object.Object {
		return object.Object{Kind: object.KindLink, Metadata: object.Metadata{Name: name}}
	}
	m := &bundle.Manifest{Objects: []object.Object{link("tcp"), link("wireguard-netstack")}}
	dir := t.TempDir()
	var added []string
	add := func(name, path string, mode int64) error {
		added = append(added, name)
		if mode != 0600 {
			t.Errorf("%s has mode %o", name, mode)
		}
		return nil
	}
	configs := map[string]json.RawMessage{
		"wireguard-netstack": json.RawMessage(`{"listenPort":7783}`),
		"tcp":                json.RawMessage(`{"x":1}`),
	}
	args, err := targetLinkConfigs(m, configs, dir, add)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"--link-config", "tcp=./link-config-0.json", "--link-config", "wireguard-netstack=./link-config-1.json"}
	if !slices.Equal(args, want) {
		t.Errorf("args %q, want %q", args, want)
	}
	if !slices.Equal(added, []string{"link-config-0.json", "link-config-1.json"}) {
		t.Errorf("uploaded %q", added)
	}
	got, err := os.ReadFile(filepath.Join(dir, "link-config-1.json"))
	if err != nil || string(got) != `{"listenPort":7783}` {
		t.Errorf("file %q, %v", got, err)
	}
	if args, err := targetLinkConfigs(m, nil, dir, add); err != nil || len(args) != 0 {
		t.Errorf("no configs: %q, %v", args, err)
	}
	if _, err := targetLinkConfigs(m, map[string]json.RawMessage{"ts": json.RawMessage(`{}`)}, dir, add); err == nil || !strings.Contains(err.Error(), `Link "ts"`) {
		t.Errorf("a Link the preset lacks: %v", err)
	}
}
