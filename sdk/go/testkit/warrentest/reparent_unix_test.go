//go:build unix

package warrentest

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func init() { RegisterHelper("double-fork", doubleFork) }

const envErrFile = "WARREN_TEST_ERR_FILE"

// doubleFork is a helper that starts the test binary with no mode, reparented:
// through a shell that backgrounds a subshell and exits at once, a subshell
// that waits until that shell is gone and only then becomes the binary (exec
// keeps its pid). Its parent is no longer the shell, and not this helper
// either, and the environment is inherited, the root among it (the helper's
// own mode is not, see enter). The binary's stderr goes to a file. In all,
// four processes: this helper, the shell, the subshell that becomes the
// binary, and a short sleep or two.
func doubleFork() int {
	script := `p=$$; ( while kill -0 "$p" 2>/dev/null; do sleep 0.02; done; exec "$0" ` + noSuite + ` 2>"$1" ) >/dev/null 2>&1 </dev/null &`
	cmd := exec.Command("sh", "-c", script, selfPath(), os.Getenv(envErrFile))
	return exitCode(cmd.Run())
}

// A child that was double forked, and so reparented away from the test
// binary (its parent has exited), is refused by the root it inherited.
func TestDoubleForkedChildWithNoModeIsRefused(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip(err)
	}
	errFile := t.TempDir() + "/stderr"
	cmd := Command(t, "double-fork")
	cmd.Env = append(cmd.Env, envErrFile+"="+errFile)
	if code, out := run(t, cmd); code != 0 {
		t.Fatalf("the helper failed with %d: %s", code, out)
	}
	var got string
	testwait.For(t, "the reparented child to be refused", func() bool {
		raw, _ := os.ReadFile(errFile)
		got = string(raw)
		return strings.Contains(got, "has no mode")
	})
}
