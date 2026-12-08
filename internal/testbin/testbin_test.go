package testbin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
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
	pre := t.TempDir()
	for _, name := range stubbed {
		// The refusal itself, not another failure such as a Go that is not the release Go.
		if err := BuildTo(context.Background(), dir, name); err == nil || !strings.Contains(err.Error(), "RootTestStub") {
			t.Errorf("Build of %s, a RootTestStub binary: %v (want the RootTestStub refusal)", name, err)
		}
		// BuildReal takes the real binary, here from the prebuilt directory.
		if err := os.WriteFile(filepath.Join(pre, name), []byte("real"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(PrebuiltEnv, pre)
	if err := BuildRealTo(context.Background(), dir, stubbed...); err != nil {
		t.Fatal(err)
	}
	for _, name := range stubbed {
		if got, _ := os.ReadFile(filepath.Join(dir, name)); string(got) != "real" {
			t.Errorf("BuildReal of %s did not use the prebuilt real binary: %q", name, got)
		}
	}
}
