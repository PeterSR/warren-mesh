package platform

import (
	"os"
	"path/filepath"
)

func defaultDirs(home string) Dirs {
	base := os.Getenv("LOCALAPPDATA")
	if base == "" {
		base = filepath.Join(home, "AppData", "Local")
	}
	base = filepath.Join(base, "w")
	return Dirs{Runtime: filepath.Join(base, "run"), State: filepath.Join(base, "state"), Lib: filepath.Join(base, "lib")}
}
