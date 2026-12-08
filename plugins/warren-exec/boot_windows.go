package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"golang.org/x/sys/windows"
)

type boot struct{}

func (boot) Install(ctx context.Context, s supervisor.Seed, print bool) error {
	args := []string{"run", "--mesh", s.Mesh, "--seed", supervisor.SeedPath(s.StateDir)}
	task := windows.ComposeCommandLine(append([]string{s.Supervisor.Path}, args...))
	fmt.Println(windows.ComposeCommandLine([]string{"schtasks", "/Create", "/SC", "ONLOGON", "/TN", "Warren-" + s.Mesh, "/TR", task, "/F"}))
	if print {
		return nil
	}
	client := supervisor.NewClient(filepath.Join(s.RuntimeDir, "lifecycle.sock"))
	defer client.Close()
	client.Token = s.Token
	if client.Do(ctx, http.MethodGet, "health", nil, nil) == nil {
		return nil
	}
	cmd := exec.Command(s.Supervisor.Path, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_CONSOLE, HideWindow: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}
func (boot) Uninstall(ctx context.Context, s supervisor.Seed) error {
	client := supervisor.NewClient(filepath.Join(s.RuntimeDir, "lifecycle.sock"))
	defer client.Close()
	client.Token = s.Token
	if err := client.Do(ctx, http.MethodPost, "stop", nil, nil); err == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(750 * time.Millisecond):
		}
	}
	query := exec.CommandContext(ctx, "schtasks", "/Query", "/TN", "Warren-"+s.Mesh)
	query.Stdout, query.Stderr = nil, nil
	if query.Run() == nil {
		cmd := exec.CommandContext(ctx, "schtasks", "/Delete", "/TN", "Warren-"+s.Mesh, "/F")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	return nil
}
