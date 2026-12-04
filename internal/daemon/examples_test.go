package daemon

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"go.yaml.in/yaml/v3"
)

// The manifests shipped in examples/ and the `warren add` templates beside
// the plugin commands (cmd/*/*.warren.yaml) are accepted by the control
// API as they are. A template's Program has no path (`warren add` fills in
// the binary), so the test gives it one.
func TestShippedManifestsApply(t *testing.T) {
	examples, _ := filepath.Glob("../../examples/*.yaml")
	templates, _ := filepath.Glob("../../cmd/*/*.warren.yaml")
	if len(examples) == 0 || len(templates) == 0 {
		t.Fatalf("found %d examples and %d templates", len(examples), len(templates))
	}
	for _, file := range append(examples, templates...) {
		t.Run(filepath.Base(file), func(t *testing.T) {
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var objects []map[string]any
			dec := yaml.NewDecoder(bytes.NewReader(raw))
			for {
				var doc map[string]any
				if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				if doc == nil {
					continue
				}
				if spec, ok := doc["spec"].(map[string]any); ok && doc["kind"] == "Program" && spec["path"] == nil {
					spec["path"] = "/bin/true"
				}
				objects = append(objects, doc)
			}
			body, err := json.Marshal(map[string]any{"objects": objects})
			if err != nil {
				t.Fatal(err)
			}
			d := start(t, tmp(t))
			if rec := request(d.controlMux(), "POST", "/v1/control/apply", string(body)); rec.Code != 200 {
				t.Fatalf("apply: %d %s", rec.Code, rec.Body)
			}
		})
	}
}
