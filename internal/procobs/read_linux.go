//go:build linux

package procobs

import (
	"bytes"
	"errors"
	"io"
	"os"
)

// maxEnviron bounds an environment read. Linux caps the argument and
// environment strings of an exec far below it.
const maxEnviron = 16 << 20

// readAll reads f to its end, as os.ReadFile does for a file whose size is
// unknown (a /proc file reads in pieces). afterFirstRead, when set by a test,
// runs between the first and second read, where an exit or exec truncates
// the result without an error.
func readAll(f *os.File) ([]byte, error) {
	var buf bytes.Buffer
	chunk := make([]byte, 512)
	for first := true; ; first = false {
		n, err := f.Read(chunk)
		buf.Write(chunk[:n])
		if first && afterFirstRead != nil {
			afterFirstRead()
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf.Bytes(), nil
			}
			return buf.Bytes(), err
		}
		if n == 0 {
			return buf.Bytes(), nil
		}
		if buf.Len() > maxEnviron {
			return nil, errors.New("environment too large")
		}
	}
}

// afterFirstRead is a test seam; see readAll.
var afterFirstRead func()
