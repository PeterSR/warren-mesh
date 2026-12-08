package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

var releaseRe = regexp.MustCompile(`(?m)^const Release = "([^"]*)"`)

// sdkRelease reads Release from the SDK's version package.
func (t *tool) sdkRelease() (string, error) {
	api, ok := t.reg.API()
	if !ok {
		return "", errors.New("the registry has no SDK module")
	}
	data, err := os.ReadFile(filepath.Join(t.root, filepath.FromSlash(api.Dir), "version", "version.go"))
	if err != nil {
		return "", err
	}
	m := releaseRe.FindSubmatch(data)
	if m == nil {
		return "", errors.New("no const Release in the SDK's version package")
	}
	return string(m[1]), nil
}

// base strips a prerelease: 0.2.0-rc.1 is 0.2.0.
func base(version string) string {
	b, _, _ := strings.Cut(version, "-")
	return b
}

// requirers are the modules that require the SDK: every module but the SDK.
func (t *tool) requirers() []modules.Module {
	var out []modules.Module
	for _, m := range t.reg.Modules {
		if m.Kind != modules.KindAPI {
			out = append(out, m)
		}
	}
	return out
}

func (t *tool) goModEdit(dir string, args ...string) error {
	cmd := exec.Command("go", append([]string{"mod", "edit"}, args...)...)
	cmd.Dir = filepath.Join(t.root, filepath.FromSlash(dir))
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: go mod edit %s: %v\n%s", dir, strings.Join(args, " "), err, out)
	}
	return nil
}

// releasePrep sets the SDK requirement of every module to the release
// version, after checking Release matches it.
func (t *tool) releasePrep(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: release-prep <version>")
	}
	version := strings.TrimPrefix(args[0], "v")
	rel, err := t.sdkRelease()
	if err != nil {
		return err
	}
	if rel != base(version) {
		return fmt.Errorf("release-prep: the SDK's Release is %q, but %s needs %q", rel, version, base(version))
	}
	api, _ := t.reg.API()
	for _, m := range t.requirers() {
		if err := t.goModEdit(m.Dir, "-require="+api.Path()+"@v"+version); err != nil {
			return err
		}
	}
	return nil
}

// releaseCheck checks a release commit: every module requires the SDK at the
// tag's version, the replace directives are the expected ones, and the SDK
// tag points at HEAD.
func (t *tool) releaseCheck(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: release-check <tag>")
	}
	version := strings.TrimPrefix(args[0], "v")
	api, ok := t.reg.API()
	if !ok {
		return errors.New("the registry has no SDK module")
	}
	var problems []string
	for _, m := range t.requirers() {
		data, err := os.ReadFile(filepath.Join(t.root, filepath.FromSlash(m.Dir), "go.mod"))
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		if got := parseGoMod(string(data)).Requires[api.Path()]; got != "v"+version {
			problems = append(problems, fmt.Sprintf("%s/go.mod requires the SDK at %q, want v%s", m.Dir, got, version))
		}
	}
	problems = append(problems, t.checkModules()...)
	tag := api.Dir + "/v" + version
	sdkCommit, err := t.git("rev-parse", "--verify", "refs/tags/"+tag+"^{commit}")
	if err != nil {
		problems = append(problems, fmt.Sprintf("the tag %s does not exist", tag))
	} else if head, err := t.git("rev-parse", "HEAD"); err != nil || strings.TrimSpace(head) != strings.TrimSpace(sdkCommit) {
		problems = append(problems, fmt.Sprintf("the tag %s does not point at HEAD", tag))
	}
	for _, p := range problems {
		fmt.Fprintln(t.stderr, p)
	}
	if len(problems) > 0 {
		return fmt.Errorf("release-check: %d problems", len(problems))
	}
	return nil
}

func (t *tool) git(args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = t.root
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, errb.String())
	}
	return out.String(), nil
}

// standaloneEdits drops the SDK replace of every module in dir (a copy of the
// tree without the SDK's source) and requires the tagged version.
func (t *tool) standaloneEdits(dir, version string) error {
	api, _ := t.reg.API()
	sub := *t
	sub.root = dir
	for _, m := range t.requirers() {
		if err := sub.goModEdit(m.Dir, "-dropreplace="+api.Path(), "-require="+api.Path()+"@v"+version); err != nil {
			return err
		}
	}
	return nil
}

// standalone proves the released modules build without the replace against
// the SDK as tagged on GitHub: it needs the network and the pushed tag.
func (t *tool) standalone(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: standalone <version>")
	}
	version := strings.TrimPrefix(args[0], "v")
	api, ok := t.reg.API()
	if !ok {
		return errors.New("the registry has no SDK module")
	}
	tmp, err := os.MkdirTemp("", "modules-standalone-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	archive := exec.Command("git", "archive", "--format=tar", "HEAD")
	archive.Dir = t.root
	untar := exec.Command("tar", "-x", "-C", tmp)
	pipe, err := archive.StdoutPipe()
	if err != nil {
		return err
	}
	untar.Stdin = pipe
	if err := untar.Start(); err != nil {
		return err
	}
	if err := archive.Run(); err != nil {
		return err
	}
	if err := untar.Wait(); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(tmp, filepath.FromSlash(api.Dir))); err != nil {
		return err
	}
	if err := t.standaloneEdits(tmp, version); err != nil {
		return err
	}
	env := append(os.Environ(), "GOWORK=off", "GOPRIVATE="+modules.Root, "GOFLAGS=-mod=mod")
	failed := 0
	for _, m := range t.requirers() {
		fmt.Fprintf(t.stderr, "== %s\n", m.Dir)
		dir := filepath.Join(tmp, filepath.FromSlash(m.Dir))
		build := exec.Command("go", "build", "-o", os.DevNull, "./...")
		build.Dir, build.Env, build.Stdout, build.Stderr = dir, env, t.stderr, t.stderr
		if err := build.Run(); err != nil {
			fmt.Fprintf(t.stderr, "%s: %v\n", m.Dir, err)
			failed++
			continue
		}
		list := exec.Command("go", "list", "-m", "-f", "{{.Version}}", api.Path())
		list.Dir, list.Env = dir, env
		out, err := list.Output()
		if err != nil || strings.TrimSpace(string(out)) != "v"+version {
			fmt.Fprintf(t.stderr, "%s: the SDK resolves to %q, want v%s\n", m.Dir, strings.TrimSpace(string(out)), version)
			failed++
		}
	}
	if failed > 0 {
		return fmt.Errorf("standalone: %d modules failed", failed)
	}
	return nil
}
