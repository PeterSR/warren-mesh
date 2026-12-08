package supervisor

import (
	"strings"
	"testing"
)

// The explanation comes before the path, so a long path is what the cut to
// 512 bytes loses.
func TestExitReasonsKeepTheExplanationBeforeALongPath(t *testing.T) {
	path := "/" + strings.Repeat("p", 600)
	for name, reason := range map[string]string{"mismatch": ImageMismatchReason(path), "unverifiable": UnverifiableReason(path)} {
		cut := reason
		if len(cut) > 512 {
			cut = cut[:512]
		}
		if !strings.HasSuffix(reason, path) {
			t.Fatalf("%s: the path comes first: %.80s", name, reason)
		}
		if !strings.Contains(cut, "Warren") {
			t.Fatalf("%s: the explanation is cut off by a long path", name)
		}
	}
}
