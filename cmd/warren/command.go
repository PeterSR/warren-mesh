package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// commandDir is where an install puts the warren command: $WARREN_BIN_DIR,
// as the install script reads it, else ~/.local/bin. "" when there is no
// home directory to put it in.
func commandDir() string {
	if dir := os.Getenv("WARREN_BIN_DIR"); dir != "" {
		return dir
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".local", "bin")
}

// placeCommand makes sure this host has a warren command once an install
// has succeeded. The install script runs warren from where it put it, so
// there is nothing to do; a burrow runs it from a staging directory that is
// removed afterwards, which left the node with no warren command. The
// running executable is copied to dir/warren unless a file is there
// already, which is never replaced: it may be the user's own. What happened
// is told on out; a failure is told and is not the install's.
func placeCommand(out io.Writer, dir string) {
	if runtime.GOOS == "windows" || dir == "" {
		return
	}
	target := filepath.Join(dir, "warren")
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(out, "warren command not placed: %v\n", err)
		return
	}
	// One open file is compared with the target and copied, so the copy is
	// what was compared.
	self, err := os.Open(exe)
	if err != nil {
		fmt.Fprintf(out, "warren command not placed: %v\n", err)
		return
	}
	defer self.Close()
	if fi, err := os.Stat(target); err == nil {
		if mine, err := self.Stat(); err != nil || !os.SameFile(fi, mine) {
			fmt.Fprintf(out, "warren command: %s exists and is kept\n", target)
		}
		return
	} else if !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(out, "warren command not placed: %v\n", err)
		return
	}
	err = func() error {
		raw, err := io.ReadAll(self)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		return fsutil.WriteNoClobber(target, raw, 0o755)
	}()
	if err != nil {
		fmt.Fprintf(out, "warren command not placed at %s: %v\n", target, err)
		return
	}
	fmt.Fprintf(out, "warren command: %s\n", target)
	if !slices.Contains(filepath.SplitList(os.Getenv("PATH")), dir) {
		fmt.Fprintf(out, "%s is not on PATH; add it, for example: export PATH=\"%s:$PATH\"\n", dir, dir)
	}
}
