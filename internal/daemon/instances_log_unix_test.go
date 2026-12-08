//go:build unix

package daemon

import (
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// An ended report of another launch than the registered one is ignored, and
// that is logged: the instance stays known, and so does its directory, until
// Warren restarts.
func TestEndedOfAnotherLaunchIsLogged(t *testing.T) {
	logs := captureLogs(t)
	root := tmp(t)
	d := start(t, root)
	apply(t, d, prog("app", "/bin/true"))
	launch := supervisor.Nonce()
	if _, err := d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i2", Launch: launch}, ""); err != nil {
		t.Fatal(err)
	}
	d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i2", Launch: supervisor.Nonce(), State: supervisor.StateEnded}})
	if !logs.Contains("ignore ended instance of another launch") {
		t.Fatal("an ignored ended report was not logged")
	}
}
