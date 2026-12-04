package testfd

import (
	"os"
	"testing"
)

// A number that was closed and reopened on another file is an addition, not
// the same descriptor.
func TestAddedSeesAReusedNumber(t *testing.T) {
	a, err := os.CreateTemp(t.TempDir(), "a")
	if err != nil {
		t.Fatal(err)
	}
	before := Snapshot(t)
	n := int(a.Fd())
	a.Close()
	b, err := os.CreateTemp(t.TempDir(), "b")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	added := Snapshot(t).Added(before)
	if _, ok := added[int(b.Fd())]; !ok {
		t.Fatalf("the new file (fd %d, a was %d) is not among the added: %v", b.Fd(), n, added)
	}
}

func TestNoLeakIsNoAddition(t *testing.T) {
	before := Snapshot(t)
	f, err := os.CreateTemp(t.TempDir(), "f")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	NoneAdded(t, before)
}

func TestSentinelSeesItsDescriptor(t *testing.T) {
	s := NewSentinel(t)
	if got := Snapshot(t).Referring(s.id); len(got) != 1 {
		t.Fatalf("%d descriptors refer to the sentinel, want 1", len(got))
	}
	s.Release()
	s.WantGone(t)
}
