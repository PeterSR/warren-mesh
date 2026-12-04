package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

// statusTimeout bounds the question to the node about its membership.
var statusTimeout = 5 * time.Second

// uninstallRefusal explains why a node still in a mesh is not uninstalled.
// The other members keep a member that is gone, and keep trying to reach it,
// until it has left and a peer acknowledged that.
const uninstallRefusal = "this node is still a member of mesh %s with %d other member(s): they would keep a dead member. Run `warren leave` first, or pass --force to uninstall anyway"

// admitUninstall refuses to uninstall a node that is an active member of a
// mesh with other members. A node that is not running cannot say, so it is
// refused too while it holds a key, unless the caller forces.
//
// A retry of an uninstall that passed the check (resumed) asks again only if
// the node answers: the failed attempt may have stopped it, but a node that
// is running again must pass.
func admitUninstall(ctl *client, stateDir string, force bool) func(context.Context, bool) error {
	return func(ctx context.Context, resumed bool) error {
		if force {
			return nil
		}
		var status daemon.Status
		sctx, cancel := context.WithTimeout(ctx, statusTimeout)
		defer cancel()
		if err := ctl.call(sctx, http.MethodGet, "/v1/control/status", nil, &status); err != nil {
			if resumed {
				return nil
			}
			if _, kerr := os.Lstat(filepath.Join(stateDir, "node.key")); errors.Is(kerr, os.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("cannot tell whether this node is still in a mesh with other members (%w): start it and run `warren leave`, or pass --force", explain(err))
		}
		switch status.State {
		case "no-mesh", "left":
			return nil
		case "leaving":
			return errors.New("this node is leaving its mesh and no peer has acknowledged that yet: wait for it, or pass --force")
		}
		if status.Mesh != "" && status.Members > 1 {
			return fmt.Errorf(uninstallRefusal, status.Mesh, status.Members-1)
		}
		return nil
	}
}

// uninstall removes the mesh from this host: see daemon.Uninstall.
func uninstall(ctx context.Context, ctl *client, mesh, stateDir, runtimeDir string, force, backup bool) error {
	return uninstallPlanned(ctx, ctl, mesh, stateDir, runtimeDir, force, backup, false)
}

// uninstallPlanned is uninstall, or with dryRun only the printed plan of it.
// The binary store is the one the install's seed records; the environment's
// only stands in for an install that has no seed.
func uninstallPlanned(ctx context.Context, ctl *client, mesh, stateDir, runtimeDir string, force, backup, dryRun bool) error {
	lib, err := filepath.Abs(libDir())
	if err != nil {
		return err
	}
	return daemon.Uninstall(ctx, daemon.UninstallOptions{Mesh: mesh, StateDir: stateDir, RuntimeDir: runtimeDir, LibDir: lib,
		Force: force, Backup: backup, DryRun: dryRun, Admit: admitUninstall(ctl, stateDir, force), Out: os.Stdout})
}
