//go:build linux

// Package userunit implements the user boot entries shared by the two plugins.
package userunit

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

type Boot struct{ Plugin string }

func (b Boot) unit(s supervisor.Seed) string { return "warren-" + b.Plugin + "-" + s.Mesh + ".service" }
func (b Boot) path(s supervisor.Seed) (string, error) {
	cfg, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(cfg, "systemd", "user", b.unit(s)), nil
}

func quote(s string) string {
	s = strings.NewReplacer("%", "%%", "$", "$$").Replace(s)
	return strconv.Quote(s)
}

func (b Boot) Install(ctx context.Context, s supervisor.Seed, print bool) error {
	text := fmt.Sprintf("[Unit]\nDescription=Warren supervisor (%s)\n\n[Service]\nType=simple\nExecStart=%s run --mesh %s --seed %s\nRestart=always\nKillMode=process\n\n[Install]\nWantedBy=default.target\n",
		s.Mesh, quote(s.Supervisor.Path), quote(s.Mesh), quote(supervisor.SeedPath(s.StateDir)))
	if print {
		_, err := fmt.Print(text)
		return err
	}
	path, err := b.path(s)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	if err := supervisor.WriteFileAtomic(path, []byte(text), 0600); err != nil {
		return err
	}
	if err := systemctl(ctx, "daemon-reload"); err != nil {
		return err
	}
	return systemctl(ctx, "enable", "--now", b.unit(s))
}

func (b Boot) Uninstall(ctx context.Context, s supervisor.Seed) error {
	path, err := b.path(s)
	if err != nil {
		return err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := systemctl(ctx, "disable", "--now", b.unit(s)); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := supervisor.SyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	return systemctl(ctx, "daemon-reload")
}

func systemctl(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "systemctl", append([]string{"--user"}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("systemctl %s: %w: %s", args[0], err, out)
	}
	return nil
}
