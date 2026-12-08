package platform

import "path/filepath"

func defaultDirs(home string) Dirs {
	state := filepath.Join(home, "Library", "Application Support", "warren")
	return Dirs{Runtime: filepath.Join(home, ".warren", "run"), State: state, Lib: filepath.Join(state, "lib")}
}
