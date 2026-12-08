package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// TestMain lets the test binary stand in for a temporary bootstrap plugin:
// it reads the sections the temporary link serves, records them and
// advertises the bootstrap capability.
func TestMain(m *testing.M) {
	if os.Getenv("WARREN_TEST_CLI") != "" {
		// The test binary runs as the warren command.
		main()
		os.Exit(0)
	}
	if os.Getenv("WARREN_TEST_ECHO") != "" {
		serveTestEcho()
	}
	if out := os.Getenv("WARREN_TEST_VIA_OUT"); out != "" {
		socket := filepath.Join(os.Getenv("WARREN_PROGRAM_DIR"), "link.sock")
		var config, shared json.RawMessage
		if err := link.ReadSections(context.Background(), socket, &config, &shared); err != nil {
			os.Exit(1)
		}
		raw, _ := json.Marshal(map[string]json.RawMessage{"config": config, "shared": shared})
		_ = os.WriteFile(out, raw, 0o600)
		c := &link.Client{Socket: socket, Self: link.Self{Name: "x", Address: "x"}, Capabilities: []string{bootstrap.Capability}}
		_ = c.Run(context.Background())
		return
	}
	os.Exit(m.Run())
}

// A temporary plugin given by absolute path is served the --via-config file
// as its config, and `{}` as its shared section.
func TestViaConfigServedAsTempLinks(t *testing.T) {
	root, err := os.MkdirTemp("", "via")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(root, "cfg.yaml")
	if err := os.WriteFile(cfg, []byte("identityFile: /k\nport: 2222\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ file, wantConfig string }{{cfg, `{"identityFile":"/k","port":2222}`}, {"", `{}`}} {
		out := filepath.Join(root, "out.json")
		os.Remove(out)
		t.Setenv("WARREN_TEST_VIA_OUT", out)
		_, closeLink, err := temporaryLink(context.Background(), root, exe, c.file)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]json.RawMessage
		testwait.For(t, "the temporary plugin to record the sections it was served", func() bool {
			raw, err := os.ReadFile(out)
			return err == nil && json.Unmarshal(raw, &got) == nil
		})
		closeLink()
		if string(got["config"]) != c.wantConfig || string(got["shared"]) != "{}" {
			t.Fatalf("file %q: served %s / %s", c.file, got["config"], got["shared"])
		}
	}
	if _, _, err := temporaryLink(context.Background(), root, exe, filepath.Join(root, "missing")); err == nil || !strings.Contains(err.Error(), "--via-config") {
		t.Fatalf("missing file: %v", err)
	}
}
