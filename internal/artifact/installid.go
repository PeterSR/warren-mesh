package artifact

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// InstallIDPath is the file in a mesh's state directory that names this
// install: a random identity made when the mesh is first installed there. The
// mesh's refs file and an uninstall record repeat it, so that an uninstall
// acts only on what belongs to the install it was asked about, not to a
// later or earlier install of the same mesh name.
func InstallIDPath(state string) string { return filepath.Join(state, "install.id") }

func validInstallID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return false
		}
	}
	return true
}

// ReadInstallID returns the install ID of a state directory, "" when it has
// none (a missing file, as on an install made before IDs existed).
func ReadInstallID(state string) (string, error) {
	raw, err := fsutil.ReadSmall(InstallIDPath(state), 256)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("install id: %w", err)
	}
	id := strings.TrimSpace(string(raw))
	if !validInstallID(id) {
		return "", fmt.Errorf("install id %s is malformed", InstallIDPath(state))
	}
	return id, nil
}

// EnsureInstallID returns the install ID of a state directory, making one if
// it has none. The caller holds the install lock.
func EnsureInstallID(state string) (string, error) {
	id, err := ReadInstallID(state)
	if err != nil || id != "" {
		return id, err
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	id = hex.EncodeToString(b[:])
	return id, fsutil.WriteAtomic(InstallIDPath(state), []byte(id+"\n"), 0o600)
}

// refsInstall is the `# install <id>` comment of a refs file, "" if none.
func refsInstall(raw []byte) string {
	for _, line := range strings.Split(string(raw), "\n") {
		if id, ok := strings.CutPrefix(strings.TrimSpace(line), "# install "); ok {
			return id
		}
	}
	return ""
}

// installID is the ID this store writes and expects: Install, else the one
// in the state directory.
func (s *Store) installID() (string, error) {
	if s.Install != "" {
		return s.Install, nil
	}
	if s.State == "" {
		return "", nil
	}
	return ReadInstallID(s.State)
}
