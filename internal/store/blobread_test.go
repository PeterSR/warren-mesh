package store

import (
	"errors"
	"testing"
)

// A write that replaces a row between the row read and the blob read of a
// snapshot read neither fails the read nor gives it a blob of another
// version: the read sees the version that was committed when it began.
func TestBlobReadsAreOneSnapshot(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v1 := e.prog("bench", mustSeq(t, s), "/bin/a")
	commitOwn(t, s, e.key, v1, "one")
	key, self := v1.Key(), e.key.Fingerprint()

	replace := func(path string) func() {
		return func() {
			s.betweenReads = nil
			commitOwn(t, s, e.key, e.prog("bench", mustSeq(t, s), path), "replace")
		}
	}
	s.betweenReads = replace("/bin/b")
	st, v, err := s.VersionBlob(key, self)
	if err != nil || st.Digest != v1.Digest.String() || v.Digest != v1.Digest {
		t.Fatalf("VersionBlob across a replace: %v %v %v", st, v, err)
	}
	if _, err := s.Blob(v1.Digest.String()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the replaced version's blob is still there, so the test proves nothing: %v", err)
	}
	cur, _ := s.Version(key, self)
	if cur.Digest == v1.Digest.String() {
		t.Fatal("the replace did not happen")
	}

	prev := cur.Digest
	s.betweenReads = replace("/bin/c")
	c, v, err := s.CommittedBlob(key)
	if err != nil || c.Digest != prev || v.Digest.String() != prev {
		t.Fatalf("CommittedBlob across a replace: %v %v %v", c, v, err)
	}

	s.betweenReads = replace("/bin/d")
	cs, err := s.ListCommittedBlobs()
	if err != nil || len(cs) == 0 {
		t.Fatalf("ListCommittedBlobs across a replace: %v %v", cs, err)
	}
	for _, c := range cs {
		if c.Version.Digest.String() != c.Digest {
			t.Fatalf("committed row %s has the blob of %s", c.Digest, c.Version.Digest)
		}
	}

	s.betweenReads = replace("/bin/e")
	sv, err := s.BySignerBlobs(self)
	if err != nil || len(sv) == 0 {
		t.Fatalf("BySignerBlobs across a replace: %v %v", sv, err)
	}
	s.betweenReads = replace("/bin/f")
	sv, err = s.SinceBlobs(0, 100)
	if err != nil || len(sv) == 0 {
		t.Fatalf("SinceBlobs across a replace: %v %v", sv, err)
	}
	for _, x := range sv {
		if x.Version.Digest.String() != x.Digest {
			t.Fatalf("row %s has the blob of %s", x.Digest, x.Version.Digest)
		}
	}
	if _, _, err := s.VersionBlob("none/none", self); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a missing row: %v", err)
	}
	if _, _, err := s.CommittedBlob("none/none"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a missing committed row: %v", err)
	}
}
