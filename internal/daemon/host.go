package daemon

import (
	"os"
	"strings"
)

func hostname() (string, error) {
	h, err := os.Hostname()
	if i := strings.IndexByte(h, '.'); i > 0 {
		h = h[:i]
	}
	return strings.ToLower(h), err
}
