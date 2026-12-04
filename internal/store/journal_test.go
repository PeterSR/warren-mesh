package store

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

func journalBytes(t *testing.T, e *env) []byte {
	t.Helper()
	b, err := os.ReadFile(journalPath(e.dir))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func writeJournal(t *testing.T, e *env, b []byte) {
	t.Helper()
	if err := os.WriteFile(journalPath(e.dir), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestJournalFrameRoundTripAndScan(t *testing.T) {
	h := jheader{Format: journalFormat, First: 7, FloorWall: 99, FloorCtr: 3, SeqBlock: 4000}
	data := h.encode()
	data = append(data, encodeFrame(7, TypeMutation, []byte(`{}`))...)
	data = append(data, encodeFrame(8, TypeMutation, []byte(`{"meta":{"a":"b"}}`))...)
	r, err := scanJournal(data)
	if err != nil || len(r.Entries) != 2 || r.Torn || r.LastNum() != 8 || r.Header != h {
		t.Fatalf("%+v %v", r, err)
	}
	// An empty journal: last is first-1.
	r, err = scanJournal(h.encode())
	if err != nil || r.LastNum() != 6 {
		t.Fatalf("empty %v %v", r, err)
	}
}

func TestJournalCorruptionStopsStart(t *testing.T) {
	e, _ := baseline(t)
	good := journalBytes(t, e)
	scan, err := scanJournal(good)
	if err != nil || len(scan.Entries) < 3 {
		t.Fatal("setup", err)
	}
	first := scan.Entries[0]
	last := scan.Entries[len(scan.Entries)-1]
	// The flip never leaves a zero byte: a last byte that reads back as
	// zero is what a torn write looks like, whatever turned it to zero.
	flip := func(off int) []byte {
		b := append([]byte{}, good...)
		m := byte(0x40)
		if b[off] == m {
			m = 0x01
		}
		b[off] ^= m
		return b
	}
	firstOff := journalHeaderLen
	lastOff := len(good) - len(last.Frame)
	cases := map[string][]byte{
		"bad magic":              flip(0),
		"bad header crc":         flip(20),
		"payload bit, first":     flip(firstOff + frameHeaderLen + 3),
		"payload bit, last":      flip(lastOff + frameHeaderLen + 3), // complete frame: not a torn tail
		"payload crc, last":      flip(len(good) - 1),
		"frame header bit, last": flip(lastOff + 9),
		"frame header crc, last": flip(lastOff + 15),
		"entry number gap": func() []byte {
			b := append([]byte{}, good[:lastOff]...)
			return append(b, encodeFrame(last.Num+5, TypeMutation, last.Payload)...)
		}(),
		"unknown type": func() []byte {
			b := append([]byte{}, good[:lastOff]...)
			return append(b, encodeFrame(last.Num, 9, last.Payload)...)
		}(),
		"repeated number": func() []byte {
			b := append([]byte{}, good...)
			return append(b, first.Frame...)
		}(),
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			e2 := &env{t: t, dir: e.dir, key: e.key, opts: e.opts}
			writeJournal(t, e2, b)
			_, err := e2.openErr()
			if !errors.Is(err, ErrJournalCorrupt) {
				t.Fatalf("want ErrJournalCorrupt, got %v", err)
			}
			// A refused start leaves the file as found.
			if got := journalBytes(t, e2); string(got) != string(b) {
				t.Fatal("journal modified by a refused start")
			}
		})
	}
	// Unknown journal format.
	b := append([]byte{}, good...)
	binary.LittleEndian.PutUint32(b[8:], 9)
	h := b[:40]
	binary.LittleEndian.PutUint32(b[40:], crc(h))
	writeJournal(t, e, b)
	if _, err := e.openErr(); !errors.Is(err, ErrJournalVersion) {
		t.Fatalf("want ErrJournalVersion, got %v", err)
	}
}

func crc(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

func TestJournalPhysicallyIncompleteFinalFrames(t *testing.T) {
	// Every prefix of a frame appended to a good journal is a torn tail.
	e, n := baseline(t)
	good := journalBytes(t, e)
	frame := encodeFrame(n+1, TypeMutation, []byte(`{"meta":{"k":"v"}}`))
	for k := 1; k < len(frame); k++ {
		writeJournal(t, e, append(append([]byte{}, good...), frame[:k]...))
		s, err := e.openErr()
		if err != nil {
			t.Fatalf("prefix %d: %v", k, err)
		}
		s.Close()
		if got := journalBytes(t, e); len(got) != len(good) {
			t.Fatalf("prefix %d: journal is %d bytes, want %d", k, len(got), len(good))
		}
	}
	// The complete frame is applied.
	writeJournal(t, e, append(append([]byte{}, good...), frame...))
	s := e.open()
	defer s.Close()
	if v, ok, _ := s.Meta("k"); !ok || v != "v" || s.Applied() != n+1 {
		t.Fatal("complete frame not replayed")
	}
}

func TestJournalNumbersConsecutiveAcrossRestarts(t *testing.T) {
	e := newEnv(t)
	for i := 0; i < 4; i++ {
		s := e.open()
		if _, err := s.Commit(&Mutation{Meta: map[string]string{"i": string(rune('a' + i))}}); err != nil {
			t.Fatal(err)
		}
		s.Close()
	}
	scan, err := scanJournal(journalBytes(t, e))
	if err != nil || len(scan.Entries) != 4 {
		t.Fatalf("%+v %v", scan, err)
	}
	for i, en := range scan.Entries {
		if en.Num != uint64(i+1) {
			t.Fatalf("entry %d numbered %d", i, en.Num)
		}
	}
}

func TestReplayRefusesUnknownMutationField(t *testing.T) {
	e := newEnv(t)
	e.open().Close()
	b := journalBytes(t, e)
	b = append(b, encodeFrame(1, TypeMutation, []byte(`{"futureField":1}`))...)
	writeJournal(t, e, b)
	if _, err := e.openErr(); !errors.Is(err, ErrJournalCorrupt) {
		t.Fatalf("want corrupt, got %v", err)
	}
}

func TestJournalEntryTooLarge(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	if _, err := s.j.append(TypeMutation, make([]byte, maxEntryLen+1)); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("%v", err)
	}
}

func journalBytes2(t *testing.T, e *env) []byte { return journalBytes(t, e) }

// compaction checkpoints first, and a database that loses the
// commits after the compaction is brought back by the entries the compaction
// kept.
func TestCompactionThenDatabaseLoss(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a", "b")
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	applied := s.Applied()
	s.Close()
	// The database file now holds everything the compaction relied on.
	keep := filepath.Join(t.TempDir(), "warren.db")
	copyFile(t, e.dir+"/warren.db", keep)

	s = e.open()
	fill(t, e, s, "c", "d")
	s.SetHLCFloor(ts(55))
	want := snapshotState(t, s)
	s.Close()
	// Power loss: the database loses everything since (an older copy comes back).
	dropWAL(e)
	copyFile(t, keep, e.dir+"/warren.db")
	s = e.open()
	defer s.Close()
	if got := snapshotState(t, s); got != want {
		t.Fatalf("not recovered after losing later commits (compaction point %d):\n%s\n%s", applied, want, got)
	}
}

func TestCompactionCheckpointsWAL(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	fill(t, e, s, "a", "b", "c")
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(e.dir + "/warren.db-wal"); err == nil && st.Size() > 0 {
		// A fully checkpointed WAL is reset on the next write, but its frames
		// must all be in the main file: read the DB file alone.
		copyDir := t.TempDir()
		copyFile(t, e.dir+"/warren.db", copyDir+"/warren.db")
		got, err := peekDB(copyDir+"/warren.db", metaApplied)
		if err != nil || got[metaApplied] != "4" {
			t.Fatalf("main file lags the checkpoint: %v %v", got, err)
		}
	}
}

// replay trusts what was validated at commit time.
func TestReplayDoesNotRevalidateStructure(t *testing.T) {
	e := newEnv(t)
	e.open().Close()
	// An envelope a stricter or different binary would refuse structurally
	// (an unknown kind), but whose bytes and signature are fine.
	payload, _ := json.Marshal(map[string]any{
		"object": map[string]any{"apiVersion": "warren/v9", "kind": "Frobnicator",
			"metadata": map[string]any{"name": "x", "scope": e.key.Fingerprint(), "created": ts(1).String(), "uid": "u"}, "spec": map[string]any{}},
		"signer": e.key.Fingerprint(), "seq": 1, "hlc": ts(2).String(), "mesh": testMesh, "deleted": false})
	b64 := base64.RawURLEncoding
	sig := e.key.Sign(append([]byte("warren-object-v1\x00"), payload...))
	env := object.Envelope{Payload: b64.EncodeToString(payload), Sig: b64.EncodeToString(sig)}
	if _, err := object.ParseVersion(env); err == nil {
		t.Fatal("setup: the envelope is structurally valid")
	}
	m := Mutation{Versions: []Put{{Envelope: env}}}
	body, _ := json.Marshal(&m)
	f, _ := os.OpenFile(journalPath(e.dir), os.O_APPEND|os.O_WRONLY, 0)
	f.Write(encodeFrame(1, TypeMutation, body))
	f.Close()
	s := e.open() // replays entry 1
	defer s.Close()
	if s.Applied() != 1 {
		t.Fatalf("applied %d", s.Applied())
	}
	st, err := s.Version("Frobnicator/"+e.key.Fingerprint()+"/x", e.key.Fingerprint())
	if err != nil || st.Seq != 1 {
		t.Fatalf("replayed version missing: %v", err)
	}
	// Reading it back does not re-validate either.
	if _, err := s.Blob(st.Digest); err != nil {
		t.Fatalf("blob: %v", err)
	}
}

// L9: replay clears meta.restored too.
func TestReplayClearsRestoredMarker(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	s.Close()
	e.opts.Restore = snap.ID
	s = e.open() // restored, nothing to replay: marker set
	if v, _, _ := s.Meta(metaRestored); v != snap.ID {
		t.Fatal("not restored")
	}
	// A crash after the journal fsync of a later commit, before its DB commit.
	s.Close()
	a := &arm{point: PointDBBeforeCommit}
	e.opts.Faults = a.faults()
	e.opts.Restore = ""
	s = e.open()
	a.on = true
	if _, err := s.Commit(&Mutation{Meta: map[string]string{"x": "1"}}); !errors.Is(err, ErrBroken) {
		t.Fatalf("want crash, got %v", err)
	}
	s.Close()
	e.opts.Faults = nil
	s = e.open() // plain replay of that entry
	defer s.Close()
	if _, ok, _ := s.Meta(metaRestored); ok {
		t.Fatal("replay left meta.restored set")
	}
}

// refs and retains after replaying Retain, Removal and Release entries match
// the original run.
func TestReplayReproducesRefsAndRetains(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	scope := e.key.Fingerprint()
	r := newKey(t)
	fill(t, e, s, "a")
	s.Close()
	stale := filepath.Join(t.TempDir(), "stale.db")
	copyFile(t, e.dir+"/warren.db", stale)
	s = e.open()
	q1 := remoteProg(t, r, scope, "q1", 1, 5)
	q2 := remoteProg(t, r, scope, "q2", 1, 5)
	q3 := remoteProg(t, r, scope, "q3", 1, 5)
	for _, m := range []*Mutation{
		{Versions: []Put{put(q1), put(q2)}},
		{Retain: []string{q1.Digest.String()}, Removals: []Removal{{Key: q1.Key(), Signer: q1.Signer}}},
		{Versions: []Put{put(q3)}, Retain: []string{q3.Digest.String(), q3.Digest.String()}},
		{Release: []string{q3.Digest.String()}},
		{Versions: []Put{put(remoteProg(t, r, scope, "q2", 2, 9))}}, // displaces q2
		{Retain: []string{q2.Digest.String()}},                      // q2 is gone: refused
	} {
		if _, err := s.Commit(m); err != nil && !errors.Is(err, ErrBadMutation) {
			t.Fatal(err)
		}
	}
	want := blobCounts(t, s)
	state := snapshotState(t, s)
	if !strings.Contains(want, ",2") && !strings.Contains(want, ",1") {
		t.Fatalf("setup holds no retains: %s", want)
	}
	s.Close()
	lagDatabase(t, e, stale)
	s = e.open()
	defer s.Close()
	if got := blobCounts(t, s); got != want {
		t.Fatalf("refs/retains differ after replay:\n%s\n%s", want, got)
	}
	if snapshotState(t, s) != state {
		t.Fatal("state differs")
	}
}

// L8: a zero-filled tail is a torn tail; other garbage is corrupt.
func TestZeroFilledJournalTail(t *testing.T) {
	e, n := baseline(t)
	good := journalBytes(t, e)
	for _, zeros := range []int{1, 17, 18, 4096} {
		writeJournal(t, e, append(append([]byte{}, good...), make([]byte, zeros)...))
		s, err := e.openErr()
		if err != nil {
			t.Fatalf("%d zero bytes: %v", zeros, err)
		}
		if s.Applied() != n {
			t.Fatal("applied changed")
		}
		s.Close()
		if got := journalBytes(t, e); len(got) != len(good) {
			t.Fatalf("%d zero bytes: tail not truncated", zeros)
		}
	}
	// A partial frame followed by zeros is one torn tail (the frame was
	// zeroed from inside its header): everything from the frame on is cut.
	frame := encodeFrame(n+1, TypeMutation, []byte(`{}`))
	writeJournal(t, e, append(append(append([]byte{}, good...), frame[:7]...), make([]byte, 40)...))
	s, err := e.openErr()
	if err != nil {
		t.Fatalf("partial frame then zeros: %v", err)
	}
	s.Close()
	if got := journalBytes(t, e); len(got) != len(good) {
		t.Fatal("partial frame then zeros not truncated")
	}
	// Non-zero garbage after the last frame stays corrupt.
	writeJournal(t, e, append(append([]byte{}, good...), make([]byte, 30)...))
	b := journalBytes(t, e)
	b[len(b)-1] = 1
	writeJournal(t, e, b)
	if _, err := e.openErr(); !errors.Is(err, ErrJournalCorrupt) {
		t.Fatalf("garbage tail: %v", err)
	}
	// A zero tail does not hide a missing entry: the same behind-DB check applies.
	data := append([]byte{}, good...)
	scan, _ := scanJournal(data)
	cut := scan.ValidEnd - int64(len(scan.Entries[len(scan.Entries)-1].Frame))
	writeJournal(t, e, append(data[:cut], make([]byte, 64)...))
	if _, err := e.openErr(); !errors.Is(err, ErrJournalBehindDB) {
		t.Fatalf("zero tail behind the database: %v", err)
	}
}

// A whole final frame damaged in its payload is corrupt even when its
// checksum happens to end in a zero byte: those zeros are the checksum's own,
// not a write that stopped short.
func TestDamagedFinalFrameWithZeroEndedChecksum(t *testing.T) {
	e, n := baseline(t)
	good := journalBytes(t, e)
	var frame []byte
	for i := 0; ; i++ {
		frame = encodeFrame(n+1, TypeMutation, []byte(fmt.Sprintf(`{"meta":{"k":"v%d"}}`, i)))
		if frame[len(frame)-1] == 0 && frame[len(frame)-2] != 0 {
			break
		}
	}
	// One bit flipped in its payload: corrupt, and left as found.
	bad := append(append([]byte{}, good...), frame...)
	bad[len(good)+frameHeaderLen+3] ^= 0x40
	writeJournal(t, e, bad)
	if _, err := e.openErr(); !errors.Is(err, ErrJournalCorrupt) {
		t.Fatalf("want ErrJournalCorrupt, got %v", err)
	}
	if string(journalBytes(t, e)) != string(bad) {
		t.Fatal("journal modified by a refused start")
	}
	// The same frame with its trailer zeroed past the first byte is torn.
	tr := append([]byte{}, frame...)
	tr[len(tr)-3], tr[len(tr)-2] = 0, 0
	writeJournal(t, e, append(append([]byte{}, good...), tr...))
	s, err := e.openErr()
	if err != nil {
		t.Fatalf("zeroed trailer: %v", err)
	}
	s.Close()
	if got := journalBytes(t, e); len(got) != len(good) {
		t.Fatal("zeroed trailer not truncated")
	}
	// Intact, the frame is applied.
	writeJournal(t, e, append(append([]byte{}, good...), frame...))
	s = e.open()
	defer s.Close()
	if s.Applied() != n+1 {
		t.Fatal("intact frame not applied")
	}
}

// A multi-page append where only the first page reached the disk.
func TestLargeFrameZeroedPastFirstPage(t *testing.T) {
	e, n := baseline(t)
	good := journalBytes(t, e)
	body := []byte(`{"meta":{"k":"` + strings.Repeat("v", 9000) + `"}}`)
	frame := encodeFrame(n+1, TypeMutation, body)
	zeroed := append([]byte{}, frame...)
	for i := 4096; i < len(zeroed); i++ {
		zeroed[i] = 0
	}
	writeJournal(t, e, append(append([]byte{}, good...), zeroed...))
	s, err := e.openErr()
	if err != nil {
		t.Fatalf("zeroed multi-page frame: %v", err)
	}
	if s.Applied() != n {
		t.Fatal("applied changed")
	}
	s.Close()
	if got := journalBytes(t, e); len(got) != len(good) {
		t.Fatal("not truncated")
	}
	// Only the last bytes (the trailer) zeroed: also torn.
	tr := append([]byte{}, frame...)
	for i := len(tr) - 3; i < len(tr); i++ {
		tr[i] = 0
	}
	writeJournal(t, e, append(append([]byte{}, good...), tr...))
	s, err = e.openErr()
	if err != nil {
		t.Fatalf("zeroed trailer: %v", err)
	}
	s.Close()
	// Non-zero damage in the middle, no zero tail: corrupt.
	bad := append([]byte{}, frame...)
	bad[5000] ^= 0xff
	writeJournal(t, e, append(append([]byte{}, good...), bad...))
	if _, err := e.openErr(); !errors.Is(err, ErrJournalCorrupt) {
		t.Fatalf("garbage in the last frame: %v", err)
	}
	// A zeroed frame cannot hide an entry the database already applied.
	writeJournal(t, e, append(append([]byte{}, good[:len(good)-30]...), zeroed...))
	if _, err := e.openErr(); err == nil {
		t.Fatal("accepted")
	}
}
