package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"go.yaml.in/yaml/v3"
)

// The warren node add template beside the binary fills the Link and Admission
// roles "ts" with this program. internal/preset holds it against the
// presets and internal/daemon applies it to a node.
func TestTemplate(t *testing.T) {
	b, err := os.ReadFile("warren-tailscale.warren.yaml")
	if err != nil {
		t.Fatal(err)
	}
	roles := map[string]bool{}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec struct {
				Program string         `yaml:"program"`
				Shared  map[string]any `yaml:"shared"`
			} `yaml:"spec"`
		}
		if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if doc.Kind == "Link" || doc.Kind == "Admission" {
			if doc.Metadata.Name != "ts" || doc.Spec.Program != "tailscale" {
				t.Fatalf("%s %+v", doc.Kind, doc)
			}
			roles[doc.Kind] = true
		}
	}
	if !roles["Link"] || !roles["Admission"] {
		t.Fatalf("roles %v", roles)
	}
}
