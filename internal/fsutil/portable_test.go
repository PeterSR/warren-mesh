package fsutil

import "testing"

func TestPortableName(t *testing.T) {
	for _, ok := range []string{"warren", "warren.exe", "a-b_c+d.1", "com10", "conx"} {
		if err := PortableName(ok); err != nil {
			t.Errorf("%q refused: %v", ok, err)
		}
	}
	for _, bad := range []string{"", ".", "..", "a.", "a b", "a/b", "é", "CON", "nul.txt", "com1", "LPT9.log", "conin$", string(make([]byte, 256))} {
		if PortableName(bad) == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
