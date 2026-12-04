package platform

import "os"

// Dirs are the per-user base directories. Each mesh lives in a subdirectory.
type Dirs struct {
	Runtime string
	State   string
	Lib     string
}

// DefaultDirs returns the directories without creating them.
func DefaultDirs() (Dirs, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return Dirs{}, err
	}
	return defaultDirs(home), nil
}
