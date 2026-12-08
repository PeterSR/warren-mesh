package fsutil

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckNotScript(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	script := write("app.sh", "#!/bin/sh\necho hi\n")
	if err := CheckNotScript(script); !errors.Is(err, ErrScript) {
		t.Fatalf("script not refused: %v", err)
	} else if !strings.Contains(err.Error(), script+" is a script (#!); Warren runs only executables it can check by hash. Use the interpreter as the path and the script as an argument, for example path: /usr/bin/python3, args: [app.py]") {
		t.Fatalf("message: %v", err)
	} else if strings.Contains(err.Error(), "\xe2\x80\x94") {
		t.Fatal("em dash in message")
	}
	for name, content := range map[string]string{
		"elf":      "\x7fELF....",
		"hashonly": "#",
		"comment":  "# not a shebang\n",
		"empty":    "",
		"bang":     "!#/bin/sh",
	} {
		if err := CheckNotScript(write(name, content)); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	if err := CheckNotScript(filepath.Join(dir, "missing")); err != nil {
		t.Errorf("missing file: %v", err)
	}
	if !IsScript([]byte("#!")) || IsScript([]byte("#")) || IsScript(nil) {
		t.Error("IsScript")
	}
}
