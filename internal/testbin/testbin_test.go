package testbin

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

func TestTemplates(t *testing.T) {
	all := Templates(t)
	for _, p := range all {
		if _, err := os.Stat(p); err != nil {
			t.Error(err)
		}
	}
	for _, b := range modules.Repo.Binaries {
		if b.Template == "" {
			if _, err := template(b.Name); err == nil {
				t.Errorf("%s has no template but template() succeeded", b.Name)
			}
			continue
		}
		if p := Template(t, b.Name); filepath.Base(p) != b.Name+".warren.yaml" {
			t.Errorf("template of %s is %s", b.Name, p)
		}
	}
	if _, err := template("no-such-binary"); err == nil {
		t.Error("an unregistered binary has a template")
	}
}

func TestBuildPrebuiltAndUnknown(t *testing.T) {
	dir := t.TempDir()
	pre := t.TempDir()
	name := modules.Repo.Binaries[0].Name
	if err := os.WriteFile(filepath.Join(pre, name), []byte("prebuilt"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv(PrebuiltEnv, pre)
	if err := BuildTo(context.Background(), dir, name); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, name)); string(got) != "prebuilt" {
		t.Errorf("the prebuilt binary was not used: %q", got)
	}
	if err := BuildTo(context.Background(), dir, "no-such-binary"); err == nil {
		t.Error("an unregistered binary was built")
	}
}

func TestRootTestStubBinaries(t *testing.T) {
	var stubbed []string
	for _, b := range modules.Repo.Binaries {
		if b.RootTestStub {
			stubbed = append(stubbed, b.Name)
		}
	}
	if len(stubbed) == 0 {
		t.Skip("no binary is a RootTestStub binary")
	}
	dir := t.TempDir()
	// Build takes the stub, on any Go and without the binary's module.
	if err := BuildTo(context.Background(), dir, stubbed...); err != nil {
		t.Fatal(err)
	}
	for _, name := range stubbed {
		file := filepath.Join(dir, name)
		if runtime.GOOS == "windows" {
			file += ".exe"
		}
		if err := fsutil.CheckNotScript(file); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if runtime.GOOS == "windows" {
			continue // no SIGTERM to send
		}
		cmd := exec.Command(file, "any", "arguments")
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		line, err := bufio.NewReader(out).ReadString('\n')
		if err != nil || line != "ready\n" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("%s: first line %q, %v", name, line, err)
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Errorf("%s did not exit 0 on SIGTERM: %v", name, err)
		}
	}
	// One prebuilt directory holds both: BuildReal takes <name>, Build takes
	// <name>-stub.
	pre := t.TempDir()
	for _, name := range stubbed {
		if err := os.WriteFile(filepath.Join(pre, name), []byte("real"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pre, name+StubSuffix), []byte("stub"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(PrebuiltEnv, pre)
	real := t.TempDir()
	if err := BuildRealTo(context.Background(), real, stubbed...); err != nil {
		t.Fatal(err)
	}
	for _, name := range stubbed {
		if got, _ := os.ReadFile(filepath.Join(real, name)); string(got) != "real" {
			t.Errorf("BuildReal of %s did not use the prebuilt real binary: %q", name, got)
		}
	}
	prebuiltStub := t.TempDir()
	if err := BuildTo(context.Background(), prebuiltStub, stubbed...); err != nil {
		t.Fatal(err)
	}
	for _, name := range stubbed {
		if got, _ := os.ReadFile(filepath.Join(prebuiltStub, name)); string(got) != "stub" {
			t.Errorf("Build of %s did not use the prebuilt stub: %q", name, got)
		}
	}
}
