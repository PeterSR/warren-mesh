package store

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// A request from a remote signer for one of this node's identities.
func remoteProg(t *testing.T, k *nodekey.Key, scope string, name string, seq uint64, pad int) *object.Version {
	t.Helper()
	spec := map[string]any{"path": "/x", "args": []string{strings.Repeat("a", pad)}}
	return signAs(t, k, mkObj(object.KindProgram, scope, name, spec, 1), seq, false)
}

func remoteTomb(t *testing.T, k *nodekey.Key, scope, name string, seq uint64) *object.Version {
	return signAs(t, k, tombOf(mkObj(object.KindProgram, scope, name, map[string]any{}, 1)), seq, true)
}

func smallLimits() *Limits {
	l := DefaultLimits()
	l.SignerBytes, l.SignerVersions, l.SignerTombstones = 10_000, 3, 2
	l.StoreBytes, l.ReserveBytes = 30_000, 5_000
	return &l
}

func TestSignerLimits(t *testing.T) {
	e := newEnv(t)
	e.opts.Limits = smallLimits()
	s := e.open()
	defer s.Close()
	r := newKey(t)
	scope := e.key.Fingerprint()
	for i := 0; i < 3; i++ {
		if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, fmt.Sprintf("p%d", i), 1, 10))}}); err != nil {
			t.Fatalf("version %d: %v", i, err)
		}
	}
	// The fourth live version is over the cap.
	_, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "p3", 1, 10))}})
	var le *LimitError
	if !errors.Is(err, ErrLimit) || !errors.As(err, &le) || le.What != "signer versions" || le.Signer != r.Fingerprint() {
		t.Fatalf("want a version limit, got %v", err)
	}
	// An update of an existing identity is not a new version.
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "p0", 2, 20))}}); err != nil {
		t.Fatalf("update: %v", err)
	}
	// Another signer has its own budget.
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, newKey(t), scope, "q", 1, 10))}}); err != nil {
		t.Fatal(err)
	}
	// The refusal journaled nothing.
	n := s.Applied()
	s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "p9", 1, 10))}})
	if s.Applied() != n {
		t.Fatal("a refused mutation was journaled")
	}
}

func TestSignerBytesChargedNet(t *testing.T) {
	e := newEnv(t)
	e.opts.Limits = smallLimits()
	e.opts.Limits.SignerVersions = 100
	s := e.open()
	defer s.Close()
	r := newKey(t)
	scope := e.key.Fingerprint()
	big := remoteProg(t, r, scope, "big", 1, 6000)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(big)}}); err != nil {
		t.Fatal(err)
	}
	// A second big one would push the signer over 10 kB.
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "big2", 1, 6000))}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("want limit, got %v", err)
	}
	// Replacing the big one by a slightly larger one costs only the difference.
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "big", 2, 6500))}}); err != nil {
		t.Fatalf("net-size update refused: %v", err)
	}
	// Shrinking is always fine, and frees space.
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "big", 3, 10))}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "big2", 1, 6000))}}); err != nil {
		t.Fatalf("freed space not reusable: %v", err)
	}
	b, live, _, _ := s.SignerUsage(r.Fingerprint())
	if live != 2 || b < 6000 {
		t.Fatalf("usage %d %d", b, live)
	}
	// Two versions in one mutation are charged together.
	e2 := newEnv(t)
	e2.opts.Limits = smallLimits()
	s2 := e2.open()
	defer s2.Close()
	_, err := s2.Commit(&Mutation{Versions: []Put{
		put(remoteProg(t, r, scope, "a", 1, 6000)), put(remoteProg(t, r, scope, "b", 1, 6000))}})
	if !errors.Is(err, ErrLimit) {
		t.Fatalf("batch not charged together: %v", err)
	}
	if _, err := s2.Version(big.Key(), r.Fingerprint()); !errors.Is(err, ErrNotFound) {
		t.Fatal("partial batch stored")
	}
}

func TestRemoteTombstoneCap(t *testing.T) {
	e := newEnv(t)
	e.opts.Limits = smallLimits()
	e.opts.Limits.SignerVersions = 100
	s := e.open()
	defer s.Close()
	r := newKey(t)
	scope := e.key.Fingerprint()
	for i := 0; i < 2; i++ {
		if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteTomb(t, r, scope, fmt.Sprintf("t%d", i), 1))}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteTomb(t, r, scope, "t2", 1))}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("third tombstone: %v", err)
	}
	_, live, tombs, _ := s.SignerUsage(r.Fingerprint())
	if live != 0 || tombs != 2 {
		t.Fatalf("usage %d %d", live, tombs)
	}
	// Replacing a tombstone by a live version frees a slot (a recreate).
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "t0", 2, 5))}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteTomb(t, r, scope, "t2", 1))}}); err != nil {
		t.Fatalf("slot not freed: %v", err)
	}
	// Endorsement tombstones are security content: they do not count.
	sub := newKey(t).Fingerprint()
	for i := 0; i < 5; i++ {
		claim := fmt.Sprintf("label:n=%d", i)
		o := tombOf(mkObj(object.KindEndorsement, r.Fingerprint(), object.EndorsementName(sub, claim), map[string]any{}, 1))
		if _, err := s.Commit(&Mutation{Versions: []Put{put(signAs(t, r, o, 1, true))}}); err != nil {
			t.Fatalf("endorsement tombstone %d: %v", i, err)
		}
	}
	// This node's own tombstones are not capped by count.
	for i := 0; i < 5; i++ {
		o := tombOf(mkObj(object.KindProgram, scope, fmt.Sprintf("own%d", i), map[string]any{}, 1))
		if _, err := s.Commit(&Mutation{Versions: []Put{put(signAs(t, e.key, o, uint64(10+i), true))}}); err != nil {
			t.Fatalf("own tombstone %d: %v", i, err)
		}
	}
}

func TestOwnNewIdentitiesRefusedBeforeDeletes(t *testing.T) {
	e := newEnv(t)
	l := DefaultLimits()
	l.SignerBytes = object.MaxPayload + 3000 // room for one small identity above the delete reserve
	e.opts.Limits = &l
	s := e.open()
	defer s.Close()
	scope := e.key.Fingerprint()
	mk := func(name string, seq uint64, pad int) *object.Version {
		return signAs(t, e.key, mkObj(object.KindProgram, scope, name, map[string]any{"path": "/x", "args": []string{strings.Repeat("a", pad)}}, 1), seq, false)
	}
	commitOwn(t, s, e.key, mk("a", 1, 100), "a")
	// Another new identity would eat into the space kept for deletes.
	v := mk("b", 2, 2800)
	if _, err := s.Commit(&Mutation{Principal: "p", Reason: "r", Versions: []Put{put(v)}, Changes: []Change{{Key: v.Key(), After: v.Digest.String()}}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("new identity near the limit: %v", err)
	}
	// Updating and deleting an existing one still works.
	commitOwn(t, s, e.key, mk("a", 3, 2000), "update a")
	del := signAs(t, e.key, tombOf(mkObj(object.KindProgram, scope, "a", map[string]any{}, 1)), 4, true)
	commitOwn(t, s, e.key, del, "delete a")
}

func TestStoreTotalAndSecurityReserve(t *testing.T) {
	e := newEnv(t)
	e.opts.Limits = smallLimits()
	e.opts.Limits.SignerBytes = 1 << 30
	e.opts.Limits.SignerVersions = 1000
	s := e.open()
	defer s.Close()
	scope := e.key.Fingerprint()
	var used int
	for i := 0; ; i++ {
		v := remoteProg(t, newKey(t), scope, "p", 1, 2000)
		if _, err := s.Commit(&Mutation{Versions: []Put{put(v)}}); err != nil {
			var le *LimitError
			if !errors.As(err, &le) || le.What != "store bytes" {
				t.Fatalf("want store bytes, got %v", err)
			}
			break
		}
		used++
		if i > 100 {
			t.Fatal("no limit")
		}
	}
	st, _ := s.Stats()
	if st.BlobBytes > 25_000 {
		t.Fatalf("ordinary content reached into the reserve: %d", st.BlobBytes)
	}
	// Security content may use the reserve: a membership Endorsement from a remote signer.
	r := newKey(t)
	sub := newKey(t).Fingerprint()
	end := signAs(t, r, mkObj(object.KindEndorsement, r.Fingerprint(), object.EndorsementName(sub, "member"),
		map[string]any{"subject": sub, "claim": "member", "expires": nil}, 1), 1, false)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(end)}}); err != nil {
		t.Fatalf("membership endorsement refused in the reserve: %v", err)
	}
	// A label endorsement is ordinary.
	lab := signAs(t, r, mkObj(object.KindEndorsement, r.Fingerprint(), object.EndorsementName(sub, "label:a=b"),
		map[string]any{"subject": sub, "claim": "label:a=b", "pad": strings.Repeat("a", 4000)}, 1), 1, false)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(lab)}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("ordinary endorsement should be refused: %v", err)
	}
	// This node's own versions use the reserve too.
	own := e.prog("mine", 5, "/m")
	if _, err := s.Commit(&Mutation{Principal: "p", Reason: "r", Versions: []Put{put(own)}, Changes: []Change{{Key: own.Key(), After: own.Digest.String()}}}); err != nil {
		t.Fatalf("own version refused in the reserve: %v", err)
	}
	// The explicit flag marks other security content.
	big := remoteProg(t, newKey(t), scope, "flagged", 1, 1500)
	if _, err := s.Commit(&Mutation{Versions: []Put{{Envelope: big.Envelope, Reserve: true}}}); err != nil {
		t.Fatalf("flagged: %v", err)
	}
	_ = used
	// Hard cap: even security content stops at the store total.
	for i := 0; i < 100; i++ {
		v := remoteProg(t, newKey(t), scope, "z", 1, 2000)
		if _, err := s.Commit(&Mutation{Versions: []Put{{Envelope: v.Envelope, Reserve: true}}}); err != nil {
			st, _ := s.Stats()
			if st.BlobBytes > 30_000 {
				t.Fatalf("store total exceeded: %d", st.BlobBytes)
			}
			return
		}
	}
	t.Fatal("hard cap never reached")
}

func TestParkingLimits(t *testing.T) {
	e := newEnv(t)
	l := DefaultLimits()
	l.ParkedPerSigner, l.ParkedRows, l.ParkedUnknownAll, l.ParkedBytes = 3, 8, 4, 1<<20
	e.opts.Limits = &l
	s := e.open()
	defer s.Close()
	scope := newKey(t).Fingerprint()
	known := newKey(t)
	for i := 0; i < 3; i++ {
		if err := s.Park(remoteProg(t, known, scope, fmt.Sprintf("p%d", i), 1, 5).Envelope, "no-claim", true); err != nil {
			t.Fatal(err)
		}
	}
	// Same digest again: no-op.
	v := remoteProg(t, known, scope, "p0", 1, 5)
	if err := s.Park(v.Envelope, "no-claim", true); err != nil {
		t.Fatal(err)
	}
	var le *LimitError
	if err := s.Park(remoteProg(t, known, scope, "p9", 1, 5).Envelope, "no-claim", true); !errors.As(err, &le) || le.What != "parked per signer" {
		t.Fatalf("per signer: %v", err)
	}
	// Unknown signers share 4 rows.
	for i := 0; i < 4; i++ {
		if err := s.Park(remoteProg(t, newKey(t), scope, "u", 1, 5).Envelope, "no-claim", false); err != nil {
			t.Fatalf("unknown %d: %v", i, err)
		}
	}
	if err := s.Park(remoteProg(t, newKey(t), scope, "u", 1, 5).Envelope, "no-claim", false); !errors.As(err, &le) || le.What != "parked unknown signers" {
		t.Fatalf("unknown signers: %v", err)
	}
	// Known signers are not held back by the unknown cap, until the total is reached.
	if err := s.Park(remoteProg(t, newKey(t), scope, "k", 1, 5).Envelope, "no-claim", true); err != nil {
		t.Fatalf("known signer: %v", err)
	}
	if err := s.Park(remoteProg(t, newKey(t), scope, "k", 1, 5).Envelope, "no-claim", true); !errors.As(err, &le) || le.What != "parked rows" {
		t.Fatalf("rows: %v", err)
	}
	rows, _ := s.Parked()
	if len(rows) != 8 {
		t.Fatalf("%d parked", len(rows))
	}
	got, err := s.Unpark(rows[0].Digest)
	if err != nil || got.Envelope.Payload == "" {
		t.Fatal(err)
	}
	if p, err := object.ParseVersion(got.Envelope); err != nil || p.Verify() != nil {
		t.Fatalf("parked envelope does not round trip: %v", err)
	}
	if _, err := s.Unpark(rows[0].Digest); !errors.Is(err, ErrNotFound) {
		t.Fatal("unparked twice")
	}
	// Bytes.
	e2 := newEnv(t)
	l2 := DefaultLimits()
	l2.ParkedBytes = 3000
	e2.opts.Limits = &l2
	s2 := e2.open()
	defer s2.Close()
	if err := s2.Park(remoteProg(t, known, scope, "a", 1, 1500).Envelope, "x", true); err != nil {
		t.Fatal(err)
	}
	if err := s2.Park(remoteProg(t, known, scope, "b", 1, 1500).Envelope, "x", true); !errors.As(err, &le) || le.What != "parked bytes" {
		t.Fatalf("bytes: %v", err)
	}
}

func TestPrunedMarker(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	scope := e.key.Fingerprint()
	live := e.prog("old", mustSeq(t, s), "/o")
	commitOwn(t, s, e.key, live, "create")
	tb := signAs(t, e.key, tombOf(mkObj(object.KindProgram, scope, "old", map[string]any{}, 1)), mustSeq(t, s), true)
	commitOwn(t, s, e.key, tb, "delete")
	key := tb.Key()
	// Prune: remove the blob and row, keep a marker.
	if _, err := s.Commit(&Mutation{Removals: []Removal{{Key: key, Signer: scope, Pruned: &Pruned{
		UID: tb.Object.Metadata.UID, Created: tb.Object.Metadata.Created.String(), Digest: tb.Digest.String(), Seq: tb.Seq}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Version(key, scope); !errors.Is(err, ErrNotFound) {
		t.Fatal("row kept")
	}
	if _, err := s.Blob(tb.Digest.String()); !errors.Is(err, ErrNotFound) {
		t.Fatal("blob kept")
	}
	// The marker is the base: none only when there is neither a row nor a marker.
	base, none, _ := s.Base(key)
	if none || base != tb.Digest.String() {
		t.Fatalf("base %q none=%v", base, none)
	}
	if _, none, _ := s.Base("Program/x/never"); !none {
		t.Fatal("never committed must be none")
	}
	// The marked digest and anything at or below the marked seq is discarded silently.
	for _, v := range []*object.Version{tb, live} {
		r, err := s.Commit(&Mutation{Versions: []Put{put(v)}})
		if err != nil || r.Stored[0] {
			t.Fatalf("seq %d stored again: %v %v", v.Seq, r, err)
		}
	}
	// A generation that would commit at or below the marker is stale.
	_, err := s.Commit(&Mutation{Principal: "p", Reason: "r", Versions: []Put{put(live)},
		Changes: []Change{{Key: key, Before: tb.Digest.String(), After: live.Digest.String()}}})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("want stale, got %v", err)
	}
	// A recreate (fresh created, higher seq, base = marker) commits and clears the marker.
	re := signAs(t, e.key, mkObj(object.KindProgram, scope, "old", map[string]any{"path": "/n"}, 99), mustSeq(t, s), false)
	if re.Object.Metadata.UID == live.Object.Metadata.UID {
		t.Fatal("recreate must get a fresh uid")
	}
	commitOwn(t, s, e.key, re, "recreate")
	if _, err := s.Pruned(key); !errors.Is(err, ErrNotFound) {
		t.Fatal("marker survived the recreate")
	}
	if c, _ := s.Committed(key); c.Digest != re.Digest.String() {
		t.Fatal("recreate not committed")
	}
}

func TestRequestOutcomes(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	req := object.DigestOf([]byte("req")).String()
	key := "Program/x/y"
	signer := newKey(t).Fingerprint()
	set := func(outcome string) *Request {
		r, err := s.SetOutcome(Outcome{Digest: req, Key: key, Signer: signer, Outcome: outcome, Reason: "why"})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := set(OutcomeHeld); r.Outcome != OutcomeHeld {
		t.Fatal(r)
	}
	// held and waiting-for-signer are retried: they can change.
	if r := set(OutcomeWaitingForSigner); r.Outcome != OutcomeWaitingForSigner {
		t.Fatal(r)
	}
	if r := set(OutcomeStaleBase); r.Outcome != OutcomeStaleBase {
		t.Fatal(r)
	}
	// A final outcome is never overwritten: a replay sees the first.
	if r := set(OutcomeNotAccepted); r.Outcome != OutcomeStaleBase {
		t.Fatalf("final outcome overwritten by %s", r.Outcome)
	}
	if _, err := s.SetOutcome(Outcome{Digest: req, Key: key, Signer: signer, Outcome: OutcomeCommitted}); err == nil {
		t.Fatal("committed set outside a generation")
	}
	if _, err := s.SetOutcome(Outcome{Digest: req, Key: key, Signer: signer, Outcome: "weird"}); err == nil {
		t.Fatal("unknown outcome")
	}
	for _, o := range []string{OutcomeCommitted, OutcomeStaleBase, OutcomeNotAccepted, OutcomeUnknownField, OutcomeUIDMismatch, OutcomeExpired, OutcomeGuardUnavailable, OutcomeSuperseded} {
		if !FinalOutcome(o) || !ValidOutcome(o) {
			t.Errorf("%s should be final", o)
		}
	}
	for _, o := range []string{OutcomeHeld, OutcomeWaitingForSigner} {
		if FinalOutcome(o) || !ValidOutcome(o) {
			t.Errorf("%s should be retried", o)
		}
	}
	if err := s.DropRequest(req); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Request(req); !errors.Is(err, ErrNotFound) {
		t.Fatal("row not dropped")
	}

	// A committed outcome is journaled inside its generation, and survives a drop.
	requester := newKey(t)
	signer = requester.Fingerprint()
	v := e.prog("p", mustSeq(t, s), "/p")
	request := signAs(t, requester, v.Object, 1, false)
	creq := request.Digest.String()
	_, err := s.Commit(&Mutation{Versions: []Put{put(request)}})
	if err != nil {
		t.Fatal(err)
	}
	o := v.Object
	o.Metadata.Annotations = map[string]string{object.AnnRequest: creq, object.AnnBy: signer}
	v = signAs(t, e.key, o, v.Seq, false)
	_, err = s.Commit(&Mutation{Principal: signer, Reason: "request", Versions: []Put{put(v)},
		Changes:  []Change{{Key: v.Key(), After: v.Digest.String()}},
		Outcomes: []Outcome{{Digest: creq, Key: v.Key(), Signer: signer, Outcome: OutcomeCommitted}}})
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Request(creq)
	if err != nil || r.Outcome != OutcomeCommitted || r.Gen != 1 || r.At == 0 {
		t.Fatalf("%+v %v", r, err)
	}
	s.DropRequest(creq)
	if _, err := s.Request(creq); err != nil {
		t.Fatal("committed outcome dropped")
	}
	// It survives a restart (replay) as well.
	s.Close()
	s = e.open()
	defer s.Close()
	if r, err := s.Request(creq); err != nil || r.Gen != 1 {
		t.Fatalf("after restart %+v %v", r, err)
	}
	if rs, _ := s.RequestsFor(v.Key()); len(rs) != 1 {
		t.Fatalf("%d requests for key", len(rs))
	}
}

func TestRetainRelease(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	r := newKey(t)
	req := remoteProg(t, r, e.key.Fingerprint(), "p", 1, 5)
	d := req.Digest.String()
	s.Commit(&Mutation{Versions: []Put{put(req)}})
	if _, err := s.Commit(&Mutation{Retain: []string{d}}); err != nil {
		t.Fatal(err)
	}
	// A newer version replaces it, but the retained blob stays.
	s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, e.key.Fingerprint(), "p", 2, 5))}})
	if n, err := s.BlobRefs(d); err != nil || n != 1 {
		t.Fatalf("retained blob refs %d %v", n, err)
	}
	if _, err := s.Commit(&Mutation{Release: []string{d}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BlobRefs(d); !errors.Is(err, ErrNotFound) {
		t.Fatal("released blob kept")
	}
	// Retaining a blob that is not there is refused in prepare, before the
	// journal (see TestPrepareRejectsUnapplicable).
	if _, err := s.Commit(&Mutation{Retain: []string{d}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("retain of a missing blob: %v", err)
	}
}

func TestConcurrentCommitsAndSeqs(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	const workers, each = 8, 25
	var wg sync.WaitGroup
	seqs := make(chan uint64, workers*each*2)
	r := newKey(t)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				n, err := s.NextSeq()
				if err != nil {
					t.Error(err)
					return
				}
				seqs <- n
				v := remoteProg(t, r, e.key.Fingerprint(), fmt.Sprintf("w%di%d", w, i), n, 5)
				if _, err := s.Commit(&Mutation{Versions: []Put{put(v)}}); err != nil {
					t.Error(err)
					return
				}
				s.Version(v.Key(), r.Fingerprint())
			}
		}(w)
	}
	wg.Wait()
	close(seqs)
	seen := map[uint64]bool{}
	for n := range seqs {
		if seen[n] {
			t.Fatalf("seq %d handed out twice", n)
		}
		seen[n] = true
	}
	if len(seen) != workers*each {
		t.Fatalf("%d seqs", len(seen))
	}
	// Journal numbers are consecutive and the database applied them all.
	scan, err := scanJournal(journalBytes2(t, e))
	if err != nil || scan.LastNum() != s.Applied() {
		t.Fatalf("%v last=%d applied=%d", err, scan.LastNum(), s.Applied())
	}
}
