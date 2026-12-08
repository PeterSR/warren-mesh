package preset

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

// The `warren node add` template beside each plugin binary applies the same
// objects as the regular presets: a node set up either way has the same
// Programs, Links, Admissions, Services and StoreAccess roles, apart from
// how a Program names its binary (a preset by artifact, add by path). In
// particular no template carries a Link section the preset does not, so
// the plugins' defaults apply to both and add never sets a shared value of
// its own.
func TestTemplatesMatchPresets(t *testing.T) {
	dir := t.TempDir()
	plugins := map[string]string{"warren-link-tcp": "tcp", "warren-link-ssh": "ssh", "warren-tailscale": "tailscale", "warren-update": "update", "warren-link-wireguard-netstack": "wireguard-netstack"}
	for _, name := range []string{"warren", "warren-systemd", "warren-link-tcp", "warren-link-ssh", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	doc, err := Build("linux-systemd", "linux/amd64", version.Release, dir)
	if err != nil {
		t.Fatal(err)
	}
	// The preset's objects by kind/name, specs as JSON maps, the
	// Programs' artifact left out.
	preset := map[string]map[string]any{}
	dec := yaml.NewDecoder(bytes.NewReader(doc))
	for first := true; ; first = false {
		var o struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec map[string]any `yaml:"spec"`
		}
		if err := dec.Decode(&o); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if first {
			continue // the header
		}
		if o.Kind == "Program" {
			delete(o.Spec, "artifact")
		}
		preset[o.Kind+"/"+o.Metadata.Name] = normal(t, o.Spec)
	}
	for binary, program := range plugins {
		file := testbin.Template(t, binary)
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		seen := 0
		for {
			var o struct {
				Kind     string `yaml:"kind"`
				Metadata struct {
					Name string `yaml:"name"`
				} `yaml:"metadata"`
				Spec map[string]any `yaml:"spec"`
			}
			if err := dec.Decode(&o); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			key := o.Kind + "/" + o.Metadata.Name
			want, ok := preset[key]
			if !ok {
				t.Errorf("%s: %s is not in the preset", file, key)
				continue
			}
			if got := normal(t, o.Spec); !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s is %v, the preset has %v", file, key, got, want)
			}
			seen++
		}
		// Every preset object of this plugin's program is in the template.
		count := 0
		for key, spec := range preset {
			if key == "Program/"+program || spec["program"] == program {
				count++
			}
		}
		if seen != count {
			t.Errorf("%s has %d objects, the preset has %d for program %s", file, seen, count, program)
		}
	}
}

func normal(t *testing.T, spec map[string]any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}
