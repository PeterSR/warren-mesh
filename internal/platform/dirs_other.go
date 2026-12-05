//go:build !darwin && !windows

package platform

import (
	"os"
	"path/filepath"
	"strconv"
)

func defaultDirs(home string) Dirs {
	run := os.Getenv("XDG_RUNTIME_DIR")
	if run == "" {
		run = filepath.Join("/tmp", "warren-"+strconv.Itoa(os.Getuid())) // tmp:ok the documented runtime fallback of platforms with no runtime directory
	} else {
		run = filepath.Join(run, "warren")
	}
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		state = filepath.Join(home, ".local", "state")
	}
	return Dirs{Runtime: run, State: filepath.Join(state, "warren"), Lib: filepath.Join(home, ".local", "lib", "warren")}
}
