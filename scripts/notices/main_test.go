package main

import (
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

func TestCollectSkipsModulesOfTheRepository(t *testing.T) {
	linked := map[string]string{}
	collect(linked, modules.Root+"/api v0.0.0-00010101000000-000000000000\n"+
		modules.Root+" v1.0.0\n"+
		"example.com/dep v1.2.3\n\n"+
		"example.com/lone\n")
	if len(linked) != 1 || linked["example.com/dep"] != "v1.2.3" {
		t.Errorf("collected %v", linked)
	}
}
