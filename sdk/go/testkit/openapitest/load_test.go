package openapitest

import (
	"testing"
)

// recorder is a testing.TB that notes a skip or a fatal instead of ending
// the test, so Load's choice can be checked.
type recorder struct {
	testing.TB
	skipped, failed bool
}

func (r *recorder) Helper()               {}
func (r *recorder) Skip(...any)           { r.skipped = true; panic(r) }
func (r *recorder) Fatal(...any)          { r.failed = true; panic(r) }
func (r *recorder) Fatalf(string, ...any) { r.failed = true; panic(r) }

func load(t *testing.T) (r *recorder) {
	r = &recorder{TB: t}
	defer func() {
		if p := recover(); p != nil && p != any(r) {
			panic(p)
		}
	}()
	Load(r, "none.yaml")
	return r
}

func TestLoadOutsideACheckout(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("CI", "")
	if r := load(t); !r.skipped || r.failed {
		t.Errorf("outside a checkout without CI: skipped %v, failed %v", r.skipped, r.failed)
	}
	t.Setenv("CI", "true")
	if r := load(t); r.skipped || !r.failed {
		t.Errorf("outside a checkout under CI: skipped %v, failed %v", r.skipped, r.failed)
	}
}
