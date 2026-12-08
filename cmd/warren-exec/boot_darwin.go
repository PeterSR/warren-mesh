package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

type boot struct{}

func bootPath(s supervisor.Seed) (string, string, error) {
	home, err := os.UserHomeDir()
	id := "org.warren.exec." + s.Mesh
	return filepath.Join(home, "Library", "LaunchAgents", id+".plist"), id, err
}

func (boot) Install(ctx context.Context, s supervisor.Seed, print bool) error {
	path, id, err := bootPath(s)
	if err != nil {
		return err
	}
	text := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>%s</string>
<key>ProgramArguments</key><array><string>%s</string><string>run</string><string>--mesh</string><string>%s</string><string>--seed</string><string>%s</string></array>
<key>KeepAlive</key><true/>
</dict></plist>
`, id, html.EscapeString(s.Supervisor.Path), s.Mesh, html.EscapeString(supervisor.SeedPath(s.StateDir)))
	if print {
		_, err := fmt.Print(text)
		return err
	}
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	if exec.CommandContext(ctx, "launchctl", "print", domain+"/"+id).Run() == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	if err := supervisor.WriteFileAtomic(path, []byte(text), 0600); err != nil {
		return err
	}
	return launchctl(ctx, "bootstrap", domain, path)
}

func (boot) Uninstall(ctx context.Context, s supervisor.Seed) error {
	path, id, err := bootPath(s)
	if err != nil {
		return err
	}
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	if exec.CommandContext(ctx, "launchctl", "print", domain+"/"+id).Run() == nil {
		if err := launchctl(ctx, "bootout", domain+"/"+id); err != nil {
			return err
		}
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return supervisor.SyncDir(filepath.Dir(path))
}
func launchctl(ctx context.Context, args ...string) error {
	out, err := exec.CommandContext(ctx, "launchctl", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("launchctl %s: %w: %s", args[0], err, out)
	}
	return nil
}
