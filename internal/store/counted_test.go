package store

import (
	"errors"
	"testing"
)

// Queries counts a plain read, the prepared Committed read and a commit, and
// stays put while the store is not used.
func TestQueriesCounts(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()

	start := s.Queries()
	if start == 0 {
		t.Fatal("opening the store ran no counted query")
	}
	if _, _, err := s.Meta("schema_version"); err != nil {
		t.Fatal(err)
	}
	afterMeta := s.Queries()
	if afterMeta <= start {
		t.Fatalf("Meta did not count: %d -> %d", start, afterMeta)
	}
	if _, err := s.Committed("none"); err != nil && !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	afterCommitted := s.Queries()
	if afterCommitted <= afterMeta {
		t.Fatalf("the prepared Committed read did not count: %d -> %d", afterMeta, afterCommitted)
	}
	commitOwn(t, s, e.key, e.prog("a", mustSeq(t, s), "/bin/a"), "count")
	afterCommit := s.Queries()
	if afterCommit <= afterCommitted {
		t.Fatalf("a commit did not count: %d -> %d", afterCommitted, afterCommit)
	}
	if got := s.Queries(); got != afterCommit {
		t.Fatalf("an unused store counted: %d -> %d", afterCommit, got)
	}
}
