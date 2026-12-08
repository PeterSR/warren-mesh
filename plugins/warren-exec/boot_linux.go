package main

import (
	"context"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/userunit"
)

type boot struct{}

func (boot) Install(ctx context.Context, s supervisor.Seed, print bool) error {
	return (userunit.Boot{Plugin: "exec"}).Install(ctx, s, print)
}
func (boot) Uninstall(ctx context.Context, s supervisor.Seed) error {
	return (userunit.Boot{Plugin: "exec"}).Uninstall(ctx, s)
}
