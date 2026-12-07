// Command supervisors is a smoke test of both supervisors in a disposable
// container: Fedora with systemd as PID 1 and a lingering user, so
// warren-systemd and warren-exec's boot entry use a real user manager that is
// not the host's. Nothing on the host is installed or started; only the
// container this program starts is removed at the end.
//
//	go run ./scripts/smoke/supervisors
//
// Needs podman (rootless is fine) and goreleaser. It runs
// scripts/release/dryrun to build and sign a release with throwaway keys, then
// inside the container:
//
//   - the warren-systemd backend tests that start transient units
//     (WARREN_TEST_SYSTEMD=1);
//   - scripts/smoke/inside, built here because the image has no Go toolchain:
//     install from the signed preset under warren-exec, run a Program, restart
//     the supervisor (adoption), upgrade the Program, switch to
//     warren-systemd, stop and start, restart again, uninstall.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Stdout, os.Stderr)
	interrupted := ctx.Err() != nil
	stop()
	switch {
	case interrupted:
		os.Exit(130)
	case err != nil:
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, stdout, stderr io.Writer) error {
	root, err := moduleRoot()
	if err != nil {
		return err
	}
	if err := os.Chdir(root); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "warren-smoke-")
	if err != nil {
		return err
	}
	name := fmt.Sprintf("warren-smoke-%d", os.Getpid())
	defer func() {
		// The container is removed even after an interrupt, so not with ctx.
		_ = exec.Command("podman", "rm", "-f", name).Run()
		os.RemoveAll(tmp)
	}()
	release := filepath.Join(tmp, "release")

	fmt.Fprintln(stdout, "== release with throwaway keys")
	var log bytes.Buffer
	dry := exec.CommandContext(ctx, "go", "run", "./scripts/release/dryrun")
	dry.Env = append(os.Environ(), "WARREN_DRY_RUN_OUT="+release)
	dry.Stdout, dry.Stderr = &log, &log
	if err := dry.Run(); err != nil {
		stderr.Write(log.Bytes())
		return fmt.Errorf("the dry run failed: %w", err)
	}
	systemd, ok := modules.Repo.Find("warren-systemd")
	if !ok {
		return errors.New("warren-systemd is not in the module registry")
	}
	// The container is Linux on the host's architecture. Its image has no Go,
	// so the test binary and the in-container program are built here.
	goEnv := append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+runtime.GOARCH)
	for _, b := range [][]string{
		{"-C", systemd.Module, "test", "-c", "-o", filepath.Join(release, "systemd.test"), systemd.Main},
		{"build", "-o", filepath.Join(release, "inside"), "./scripts/smoke/inside"},
	} {
		if err := runCmd(ctx, goEnv, stderr, stderr, "go", b...); err != nil {
			return err
		}
	}
	if err := chmodReadable(release); err != nil {
		return err
	}

	fmt.Fprintln(stdout, "== container")
	if err := runCmd(ctx, nil, nil, stderr, "podman", "build", "-q", "-t", "localhost/warren-smoke:latest",
		"-f", "scripts/smoke/Containerfile", "scripts/smoke"); err != nil {
		return err
	}
	if err := runCmd(ctx, nil, nil, stderr, "podman", "run", "-d", "--name", name, "--systemd=always",
		"-v", release+":/smoke:ro,Z", "localhost/warren-smoke:latest"); err != nil {
		return err
	}
	ready := false
	for i := 0; i <= 120 && !ready; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
		}
		ready = runCmd(ctx, nil, nil, nil, "podman", "exec", "-u", "smoke", "-e", "XDG_RUNTIME_DIR=/run/user/1000",
			name, "systemctl", "--user", "is-system-running") == nil
	}
	if !ready {
		return errors.New("the container's user manager did not start")
	}

	fmt.Fprintln(stdout, "== warren-systemd backend tests")
	if err := runCmd(ctx, nil, stdout, stderr, "podman", "exec", "-u", "smoke", "-w", "/home/smoke",
		"-e", "XDG_RUNTIME_DIR=/run/user/1000", "-e", "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1000/bus",
		"-e", "WARREN_TEST_SYSTEMD=1", name, "/smoke/systemd.test", "-test.v", "-test.count=1"); err != nil {
		return err
	}

	fmt.Fprintln(stdout, "== supervisors")
	return runCmd(ctx, nil, stdout, stderr, "podman", "exec", "-u", "smoke", "-w", "/home/smoke", name, "/smoke/inside")
}

// moduleRoot is the directory of the module this program is run in.
func moduleRoot() (string, error) {
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		return "", err
	}
	mod := strings.TrimSpace(string(out))
	if mod == "" || mod == os.DevNull {
		return "", errors.New("run it inside the warren-mesh module")
	}
	return filepath.Dir(mod), nil
}

// runCmd runs a program, with the given environment (nil inherits) and output
// (nil discards).
func runCmd(ctx context.Context, env []string, stdout, stderr io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env, cmd.Stdout, cmd.Stderr = env, stdout, stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}

// chmodReadable is `chmod -R a+rX`: everything readable by all, and
// directories and executables searchable and executable by all.
func chmodReadable(dir string) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		mode := fi.Mode().Perm() | 0o444
		if d.IsDir() || mode&0o111 != 0 {
			mode |= 0o111
		}
		return os.Chmod(path, mode)
	})
}
