package store

import (
	"errors"
	"os"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

func TestCommittedRequestAndReferenceReplayTogether(t *testing.T) {
	e := newEnv(t)
	fault := &arm{point: PointDBBeforeCommit}
	e.opts.Faults = fault.faults()
	s := e.open()
	requester := newKey(t)
	key := requester.Fingerprint()
	o := mkObj(object.KindProgram, e.key.Fingerprint(), "runner", map[string]string{"path": "/runner"}, 1)
	request := signAs(t, requester, o, 1, false)
	digest := request.Digest.String()
	if _, err := s.Commit(&Mutation{Versions: []Put{put(request)}}); err != nil {
		t.Fatal(err)
	}
	o.Metadata.Annotations = map[string]string{object.AnnBy: key, object.AnnRequest: digest}
	commit := signAs(t, e.key, o, mustSeq(t, s), false)
	fault.on = true
	_, err := s.Commit(&Mutation{Principal: key, Reason: "request", Versions: []Put{put(commit)},
		Changes:  []Change{{Key: commit.Key(), After: commit.Digest.String()}},
		Outcomes: []Outcome{{Digest: digest, Key: request.Key(), Signer: key, Outcome: OutcomeCommitted}}})
	if !errors.Is(err, ErrBroken) {
		t.Fatal("wanted a failure after fsync", err)
	}
	s.Close()
	e.opts.Faults = nil
	s = e.open()
	defer s.Close()
	row, err := s.Committed(commit.Key())
	if err != nil || row.Digest != commit.Digest.String() {
		t.Fatalf("committed state after replay: %+v, %v", row, err)
	}
	outcome, err := s.Request(digest)
	if err != nil || outcome.Outcome != OutcomeCommitted || outcome.Gen != row.Gen {
		t.Fatalf("outcome after replay: %+v, %v", outcome, err)
	}
	o.Metadata.Annotations = nil
	successor := signAs(t, requester, o, 2, false)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(successor)}}); err != nil {
		t.Fatal(err)
	}
	if refs, err := s.BlobRefs(digest); err != nil || refs != 1 {
		t.Fatalf("commit pin after displacement: %d, %v", refs, err)
	}
	local := signAs(t, e.key, o, mustSeq(t, s), false)
	if _, err := s.Commit(&Mutation{Principal: e.key.Fingerprint(), Reason: "local", Versions: []Put{put(local)},
		Changes: []Change{{Key: local.Key(), Before: row.Digest, After: local.Digest.String()}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Blob(digest); !errors.Is(err, ErrNotFound) {
		t.Fatal("updating the committed reference did not release its old request", err)
	}
}

func TestDeleteByReplaysLegacyCleanup(t *testing.T) {
	e := newEnv(t)
	if err := os.MkdirAll(e.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := createJournal(journalPath(e.dir), jheader{First: 1, Format: 1}); err != nil {
		t.Fatal(err)
	}
	fault := &arm{point: PointDBBeforeCommit}
	e.opts.Faults = fault.faults()
	s := e.open()
	deployer := newKey(t).Fingerprint()
	other := newKey(t).Fingerprint()
	if _, err := s.db.Exec(`INSERT INTO applied(dist_uid, dist_digest, dist_signer)
		VALUES ('one','one',?), ('two','two',?)`, deployer, other); err != nil {
		t.Fatal(err)
	}
	current := e.prog("runner", mustSeq(t, s), "/runner")
	commitOwn(t, s, e.key, current, "fixture")
	tomb := signAs(t, e.key, tombOf(current.Object), mustSeq(t, s), true)
	fault.on = true
	_, err := s.Commit(&Mutation{DeleteAppliedBy: deployer, Principal: e.key.Fingerprint(), Reason: "delete-by",
		Versions: []Put{put(tomb)}, Changes: []Change{{Key: tomb.Key(), Before: current.Digest.String(), After: tomb.Digest.String()}}})
	if !errors.Is(err, ErrBroken) {
		t.Fatal("wanted a failure after fsync", err)
	}
	s.Close()
	e.opts.Faults = nil
	s = e.open()
	defer s.Close()
	if s.j.format != journalFormat {
		t.Fatal("the legacy journal was not upgraded")
	}
	c, err := s.Committed(tomb.Key())
	if err != nil || c.Digest != tomb.Digest.String() {
		t.Fatalf("cleanup generation after replay: %+v, %v", c, err)
	}
	var only string
	if err := s.db.QueryRow(`SELECT group_concat(dist_signer) FROM applied`).Scan(&only); err != nil || only != other {
		t.Fatalf("remaining applied signer: %q, %v", only, err)
	}
}

func TestSupersededUnevaluatedRequestsTakeNoBudget(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	requester := newKey(t)
	o := mkObj(object.KindProgram, e.key.Fingerprint(), "runner", map[string]string{"path": "/runner"}, 1)
	for seq := uint64(1); seq <= 12; seq++ {
		if _, err := s.Commit(&Mutation{Versions: []Put{put(signAs(t, requester, o, seq, false))}}); err != nil {
			t.Fatal(err)
		}
	}
	room, err := s.RequestBudget(requester.Fingerprint())
	if err != nil || !room {
		t.Fatalf("superseded requests were charged: room %v, %v", room, err)
	}
	// They still count toward the receive-time limit.
	intake, err := s.RequestIntake(requester.Fingerprint())
	if err != nil || intake {
		t.Fatalf("superseded requests were not counted at receive time: room %v, %v", intake, err)
	}
}
