package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A Link section file is read as JSON first, so a value keeps what it has in
// the file; YAML is the fallback for what is not JSON.
func TestLinkSectionFilesJSONThenYAML(t *testing.T) {
	// "\/" is a valid JSON escape that YAML refuses; 1e3 and "0123" must stay
	// what JSON says they are.
	asJSON := writeTemp(t, "a.json", `{"path": "a\/b", "exp": 1e3, "s": "0123"}`)
	got, err := parseLinkSections("--link-shared", []string{"tcp=" + asJSON})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"path":"a\/b","exp":1e3,"s":"0123"}`
	if string(got["tcp"]) != want {
		t.Fatalf("json: %s, want %s", got["tcp"], want)
	}
	asYAML := writeTemp(t, "a.yaml", "port: 7791\nlist: [a, b]\n")
	if got, err = parseLinkSections("--link-config", []string{"tcp=" + asYAML}); err != nil || string(got["tcp"]) != `{"list":["a","b"],"port":7791}` {
		t.Fatalf("yaml: %v %s", err, got["tcp"])
	}
	for name, content := range map[string]string{"list": "[1]", "scalar": "x", "null": "null", "empty": ""} {
		if _, err := parseLinkSections("--link-shared", []string{"tcp=" + writeTemp(t, name, content)}); err == nil {
			t.Errorf("%s is accepted as a section", name)
		}
	}
	if _, err := parseLinkSections("--link-shared", []string{"tcp=" + asYAML, "tcp=" + asYAML}); err == nil || !strings.Contains(err.Error(), "--link-shared names Link") {
		t.Errorf("duplicate: %v", err)
	}
}

// A section keeps its exact bytes: big integers are not rounded through
// float64 and <, > and & are not HTML-escaped (which would also grow it past
// the section cap).
func TestLinkSectionsKeepNumbersUnescaped(t *testing.T) {
	got, err := parseLinkSections("--link-shared", []string{"tcp=" + writeTemp(t, "a.json", "{\"n\": 9007199254740993,\n \"s\":\"<a>&\"}")})
	if err != nil || string(got["tcp"]) != `{"n":9007199254740993,"s":"<a>&"}` {
		t.Fatalf("json: %v %s", err, got["tcp"])
	}
	got, err = parseLinkSections("--link-shared", []string{"tcp=" + writeTemp(t, "a.yaml", "n: 9007199254740993\ns: \"<a>&\"\n")})
	if err != nil || string(got["tcp"]) != `{"n":9007199254740993,"s":"<a>&"}` {
		t.Fatalf("yaml: %v %s", err, got["tcp"])
	}
	big := `{"s":"` + strings.Repeat("<", int(object.MaxLinkSection)-8) + `"}`
	if got, err = parseLinkSections("--link-shared", []string{"tcp=" + writeTemp(t, "big.json", big)}); err != nil || len(got["tcp"]) > int(object.MaxLinkSection) {
		t.Fatalf("big json: %v %d", err, len(got["tcp"]))
	}
	bigYAML := "s: \"" + strings.Repeat("<", int(object.MaxLinkSection)-8) + "\"\n"
	if got, err = parseLinkSections("--link-shared", []string{"tcp=" + writeTemp(t, "big.yaml", bigYAML)}); err != nil || len(got["tcp"]) > int(object.MaxLinkSection) {
		t.Fatalf("big yaml: %v %d", err, len(got["tcp"]))
	}
}

func TestLinkDifferenceNamesSection(t *testing.T) {
	if err := linkDifference("--link-shared", `{"tcp":{"a":1}}`, `{"tcp":{"a":1}}`); err != nil {
		t.Fatal(err)
	}
	err := linkDifference("--link-shared", `{"tcp":{"a":1},"ssh":{"b":1}}`, `{"tcp":{"a":2},"ssh":{"b":1},"ts":{}}`)
	if err == nil || !strings.Contains(err.Error(), "shared of Link tcp, ts") || strings.Contains(err.Error(), "ssh") {
		t.Fatalf("%v", err)
	}
	if err := linkDifference("--link-config", "", `{"tcp":{}}`); err == nil || !strings.Contains(err.Error(), "config of Link tcp") {
		t.Fatalf("%v", err)
	}
}

// --supervisor cannot be combined with Link values on an existing install,
// whether it only selects a supervisor or carries a preset.
func TestInstallRefusesSupervisorWithLinkValues(t *testing.T) {
	for _, flag := range []string{"config", "shared"} {
		root, err := os.MkdirTemp("/tmp", "li")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(root) })
		state, run, lib := filepath.Join(root, "s", "m"), filepath.Join(root, "r", "m"), filepath.Join(root, "l")
		os.MkdirAll(state, 0o700)
		opt := daemon.InstallOptions{Mesh: "m", StateDir: state, RuntimeDir: run, LibDir: lib, Supervisor: "/bin/true"}
		f := installFlags{}
		section := map[string][]byte{"tcp": []byte(`{"a":1}`)}
		if flag == "config" {
			f.LinkConfigs = rawMap(section)
		} else {
			f.LinkShared = rawMap(section)
		}
		// Only a supervisor: the Link values would be ignored.
		if err := install(context.Background(), opt, f, nil); err == nil || !strings.Contains(err.Error(), "--supervisor cannot be combined with --link-config or --link-shared") {
			t.Fatalf("%s, supervisor only: %v", flag, err)
		}
		// An install already recorded here, now with a preset and --supervisor.
		if err := saveRecord(filepath.Join(state, "install.json"), installState{Mode: "init"}); err != nil {
			t.Fatal(err)
		}
		f.Preset = "linux-exec"
		if err := install(context.Background(), opt, f, nil); err == nil || !strings.Contains(err.Error(), "--supervisor cannot be combined with --link-config or --link-shared") {
			t.Fatalf("%s, existing install: %v", flag, err)
		}
	}
}

func rawMap(m map[string][]byte) map[string]json.RawMessage {
	out := map[string]json.RawMessage{}
	for k, v := range m {
		out[k] = v
	}
	return out
}
