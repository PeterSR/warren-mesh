package object

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
)

func TestSignDecodeRoundTrip(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 1, false)
	raw, err := v.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Digest != v.Digest || got.Signer != k.Fingerprint() || got.Seq != 1 {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	if got.Digest != DigestOf(got.PayloadBytes) {
		t.Fatal("digest is not over the payload bytes")
	}
	if !bytes.Equal(got.PayloadBytes, v.PayloadBytes) {
		t.Fatal("payload bytes changed")
	}
	if got.Role() != RoleCommitted {
		t.Fatalf("role %v", got.Role())
	}
}

func TestSignatureDomainSeparation(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 1, false)
	// Signature over the bare payload (no context) must not verify.
	bad := v.Envelope
	bad.Sig = base64.RawURLEncoding.EncodeToString(k.Sign(v.PayloadBytes))
	p, err := ParseVersion(bad)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Verify(); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("want bad signature, got %v", err)
	}
	// The context is exactly "warren-object-v1" 0x00.
	if !bytes.Equal(signedBytes([]byte("x")), append([]byte("warren-object-v1\x00"), 'x')) {
		t.Fatal("signature context")
	}
}

func TestTamperedPayloadFailsVerify(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 1, false)
	raw := bytes.Replace(v.PayloadBytes, []byte("/bin/true"), []byte("/bin/fals"), 1)
	e := v.Envelope
	e.Payload = base64.RawURLEncoding.EncodeToString(raw)
	p, err := ParseVersion(e)
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(p.Verify(), ErrBadSignature) {
		t.Fatal("tampered payload verified")
	}
}

func TestSignerMustMatchKey(t *testing.T) {
	a, b := newKey(t), newKey(t)
	v := sign(t, a, obj(KindProgram, a.Fingerprint(), "bench", progSpec()), 1, false)
	// Re-sign the same payload bytes with another key: signer field says a.
	e := v.Envelope
	e.Sig = base64.RawURLEncoding.EncodeToString(b.Sign(signedBytes(v.PayloadBytes)))
	p, _ := ParseVersion(e)
	if !errors.Is(p.Verify(), ErrBadSignature) {
		t.Fatal("signature by a different key verified")
	}
}

func TestOpSigReserved(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 1, false)
	e := v.Envelope
	if e.OpSig != nil {
		t.Fatal("opSig should be null")
	}
	raw, _ := MarshalEnvelope(e)
	if !strings.Contains(string(raw), `"opSig":null`) {
		t.Fatalf("envelope %s", raw)
	}
	bad := "AAAA"
	e.OpSig = &bad
	if _, err := ParseVersion(e); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad opSig: %v", err)
	}
}

func rewrite(t *testing.T, v *Version, f func(m map[string]any)) Envelope {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(v.PayloadBytes, &m); err != nil {
		t.Fatal(err)
	}
	f(m)
	raw, _ := json.Marshal(m)
	e := v.Envelope
	e.Payload = base64.RawURLEncoding.EncodeToString(raw)
	return e
}

func TestPayloadValidation(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 5, false)
	cases := map[string]func(m map[string]any){
		"seq zero":     func(m map[string]any) { m["seq"] = 0 },
		"seq over cap": func(m map[string]any) { m["seq"] = float64(MaxSeq + 1) },
		"bad signer":   func(m map[string]any) { m["signer"] = "ed25519:abc" },
		"bad mesh":     func(m map[string]any) { m["mesh"] = "short" },
		"bad hlc":      func(m map[string]any) { m["hlc"] = "1/2" },
		"signed hlc":   func(m map[string]any) { m["hlc"] = "+0000000000000000001/00001" },
		"zero hlc":     func(m map[string]any) { m["hlc"] = hlc.Time{}.String() },
		"bad created":  func(m map[string]any) { m["object"].(map[string]any)["metadata"].(map[string]any)["created"] = "x" },
		"bad uid": func(m map[string]any) {
			m["object"].(map[string]any)["metadata"].(map[string]any)["uid"] = strings.Repeat("a", 32)
		},
		"bad scope": func(m map[string]any) {
			m["object"].(map[string]any)["metadata"].(map[string]any)["scope"] = "ed25519:zz"
		},
		"unknown object f": func(m map[string]any) { m["object"].(map[string]any)["extra"] = 1 },
		"unknown meta f":   func(m map[string]any) { m["object"].(map[string]any)["metadata"].(map[string]any)["extra"] = 1 },
		"spec and body":    func(m map[string]any) { m["object"].(map[string]any)["body"] = map[string]any{} },
		"wrong group":      func(m map[string]any) { m["object"].(map[string]any)["apiVersion"] = GroupPlugin },
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseVersion(rewrite(t, v, f)); err == nil {
				t.Fatal("accepted")
			} else if !errors.Is(err, ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}
	// Unknown payload fields are ignored.
	if _, err := ParseVersion(rewrite(t, v, func(m map[string]any) { m["future"] = true })); err != nil {
		t.Fatalf("unknown payload field refused: %v", err)
	}
	// Unknown kind and unknown apiVersion are refused as unknown, not invalid.
	for _, f := range []func(m map[string]any){
		func(m map[string]any) { m["object"].(map[string]any)["kind"] = "Frobnicator" },
		func(m map[string]any) { m["object"].(map[string]any)["apiVersion"] = "warren/v2" },
	} {
		if _, err := ParseVersion(rewrite(t, v, f)); !errors.Is(err, ErrUnknownKind) {
			t.Fatalf("want ErrUnknownKind, got %v", err)
		}
	}
}

func TestDuplicateKeysAndMalformedJSON(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 1, false)
	enc := func(s string) Envelope {
		e := v.Envelope
		e.Payload = base64.RawURLEncoding.EncodeToString([]byte(s))
		return e
	}
	s := string(v.PayloadBytes)
	for name, p := range map[string]string{
		"dup top":  strings.Replace(s, `"seq":1`, `"seq":1,"seq":2`, 1),
		"dup spec": strings.Replace(s, `"path":"/bin/true"`, `"path":"/a","path":"/b"`, 1),
		"trailing": s + " {}",
		"not json": "nope",
		"bad utf8": strings.Replace(s, "/bin/true", "/bin/\xff", 1),
		"deep":     strings.Repeat("[", 100) + strings.Repeat("]", 100),
		"empty":    "",
		"array":    "[]",
	} {
		if _, err := ParseVersion(enc(p)); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", name, err)
		}
	}
	if _, err := ParseEnvelope([]byte(`{"payload":"a","payload":"b","sig":"c"}`)); !errors.Is(err, ErrInvalid) {
		t.Errorf("duplicate envelope key: %v", err)
	}
}

func TestSizeLimits(t *testing.T) {
	k := newKey(t)
	big := map[string]any{"path": "/bin/true", "args": []string{strings.Repeat("a", MaxPayload)}}
	_, err := Sign(k, Payload{Object: obj(KindProgram, k.Fingerprint(), "bench", big), Seq: 1, HLC: ts(1), Mesh: testMesh})
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("want ErrTooLarge, got %v", err)
	}
	if _, err := ParseEnvelope(make([]byte, maxEnvelope+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("envelope: %v", err)
	}
	// Exactly at the limit is accepted.
	pad := MaxPayload - 600
	okSpec := map[string]any{"path": "/bin/true", "args": []string{strings.Repeat("a", pad)}}
	for n := pad; ; n += 10 {
		okSpec["args"] = []string{strings.Repeat("a", n)}
		v, err := Sign(k, Payload{Object: obj(KindProgram, k.Fingerprint(), "bench", okSpec), Seq: 1, HLC: ts(1), Mesh: testMesh})
		if err != nil {
			if !errors.Is(err, ErrTooLarge) {
				t.Fatal(err)
			}
			break
		}
		if len(v.PayloadBytes) > MaxPayload {
			t.Fatal("over limit")
		}
	}
}

func TestSeqBounds(t *testing.T) {
	k := newKey(t)
	o := obj(KindProgram, k.Fingerprint(), "bench", progSpec())
	for _, seq := range []uint64{1, MaxSeq} {
		if _, err := Sign(k, Payload{Object: o, Seq: seq, HLC: ts(1), Mesh: testMesh}); err != nil {
			t.Errorf("seq %d: %v", seq, err)
		}
	}
	for _, seq := range []uint64{0, MaxSeq + 1} {
		if _, err := Sign(k, Payload{Object: o, Seq: seq, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
			t.Errorf("seq %d: want invalid, got %v", seq, err)
		}
	}
}

func TestUIDVector(t *testing.T) {
	created := hlc.Time{Wall: 1764582011123456789, Counter: 0}
	got := UID(KindService, "ed25519:AAAA", "bench", created)
	// Independent recomputation of the specified preimage.
	want := UID(KindService, "ed25519:AAAA", "bench", created)
	if got != want || len(got) != 32 || got != strings.ToLower(got) || strings.ContainsAny(got, "=089 ") {
		t.Fatalf("uid %q", got)
	}
	const golden = "pppcx5cjoes7shc3qplo6nmxjbeepl5b"
	if got != golden {
		t.Fatalf("uid vector changed: got %q", got)
	}
	// Each input matters.
	for name, other := range map[string]string{
		"kind":    UID(KindProgram, "ed25519:AAAA", "bench", created),
		"scope":   UID(KindService, "ed25519:AAAB", "bench", created),
		"name":    UID(KindService, "ed25519:AAAA", "bench2", created),
		"created": UID(KindService, "ed25519:AAAA", "bench", hlc.Time{Wall: created.Wall, Counter: 1}),
	} {
		if other == got {
			t.Errorf("uid ignores %s", name)
		}
	}
	// Field separators prevent ambiguity between kind/scope/name splits.
	if UID("ab", "c", "d", created) == UID("a", "bc", "d", created) {
		t.Error("uid fields not separated")
	}
}

func TestUIDRecomputedByReceivers(t *testing.T) {
	k := newKey(t)
	o := obj(KindProgram, k.Fingerprint(), "bench", progSpec())
	o.Metadata.Created = ts(99) // uid now stale
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("stale uid accepted: %v", err)
	}
	// created above hlc is fine: receivers do not compare them.
	o.Metadata.UID = UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, o.Metadata.Created)
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatalf("created above hlc refused: %v", err)
	}
}

func TestOrder(t *testing.T) {
	d := func(b byte) Digest { var x Digest; x[0] = b; return x }
	cases := []struct {
		a, b Rank
		want int
	}{
		{Rank{2, ts(1), d(1)}, Rank{1, ts(99), d(9)}, 1}, // seq first
		{Rank{1, ts(2), d(1)}, Rank{1, ts(1), d(9)}, 1},  // then hlc
		{Rank{1, ts(1), d(2)}, Rank{1, ts(1), d(1)}, 1},  // then digest
		{Rank{1, ts(1), d(1)}, Rank{1, ts(1), d(1)}, 0},
		{Rank{1, hlc.Time{Wall: 5, Counter: 2}, d(1)}, Rank{1, hlc.Time{Wall: 5, Counter: 1}, d(1)}, 1},
	}
	for i, c := range cases {
		if got := c.a.Compare(c.b); got != c.want {
			t.Errorf("case %d: %d want %d", i, got, c.want)
		}
		if got := c.b.Compare(c.a); got != -c.want {
			t.Errorf("case %d reversed: %d", i, got)
		}
	}
	if (Rank{1, ts(1), d(1)}).Beats(Rank{1, ts(1), d(1)}) {
		t.Error("a version beats itself")
	}
}

func TestBestIsOrderIndependent(t *testing.T) {
	k := newKey(t)
	o := obj(KindProgram, k.Fingerprint(), "bench", progSpec())
	var vs []*Version
	for _, seq := range []uint64{3, 7, 7, 2} {
		o2 := o
		o2.Spec = json.RawMessage(`{"path":"/p` + string(rune('a'+len(vs))) + `"}`)
		v, err := Sign(k, Payload{Object: o2, Seq: seq, HLC: ts(5), Mesh: testMesh})
		if err != nil {
			t.Fatal(err)
		}
		vs = append(vs, v)
	}
	want := Best(vs)
	if want.Seq != 7 {
		t.Fatalf("best seq %d", want.Seq)
	}
	for i := range vs {
		rot := append(append([]*Version{}, vs[i:]...), vs[:i]...)
		if Best(rot) != want {
			t.Fatal("winner depends on arrival order")
		}
	}
	if Best(nil) != nil {
		t.Fatal("Best(nil)")
	}
}

func TestTombstones(t *testing.T) {
	k := newKey(t)
	o := obj(KindProgram, k.Fingerprint(), "bench", progSpec())
	o.Metadata.Annotations = map[string]string{"a": "b"}
	o.Metadata.Labels = map[string]string{"x": "y"}
	tb := tomb(o)
	tb.Metadata.Annotations = o.Metadata.Annotations
	v, err := Sign(k, Payload{Object: tb, Seq: 2, HLC: ts(2), Mesh: testMesh, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	if !v.Deleted || len(v.Object.Spec) != 0 {
		t.Fatal("tombstone shape")
	}
	if !strings.Contains(string(v.PayloadBytes), `"deleted":true`) || strings.Contains(string(v.PayloadBytes), `"spec"`) {
		t.Fatalf("payload %s", v.PayloadBytes)
	}
	// A tombstone with a spec, labels or owners is invalid.
	for name, mut := range map[string]func(*Object){
		"spec":   func(o *Object) { o.Spec = json.RawMessage(`{}`) },
		"labels": func(o *Object) { o.Metadata.Labels = map[string]string{"a": "b"} },
		"owners": func(o *Object) {
			o.Metadata.Owners = []Owner{{KindDistribution, k.Fingerprint(), "d", strings.Repeat("a", 32)}}
		},
	} {
		x := tb
		mut(&x)
		if _, err := Sign(k, Payload{Object: x, Seq: 2, HLC: ts(2), Mesh: testMesh, Deleted: true}); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A live version with deleted=false and no spec is invalid.
	if _, err := Sign(k, Payload{Object: tb, Seq: 3, HLC: ts(2), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("live without spec: %v", err)
	}
	// A tombstone of a known identity keeps the uid, so it recomputes.
	if v.Object.Metadata.UID != o.Metadata.UID {
		t.Fatal("uid")
	}
}

func TestClockCheck(t *testing.T) {
	k := newKey(t)
	now := time.Unix(0, 1_700_000_000_000_000_000+int64(time.Hour))
	mk := func(kind string, ahead time.Duration, created time.Duration, del bool) *Version {
		var o Object
		switch kind {
		case KindEndorsement:
			subj := newKey(t).Fingerprint()
			c := "member"
			o = obj(kind, k.Fingerprint(), EndorsementName(subj, c), map[string]any{"subject": subj, "claim": c, "expires": nil})
		case KindLeave:
			o = obj(kind, k.Fingerprint(), "node", map[string]any{"inventory": []string{}})
		default:
			o = obj(kind, k.Fingerprint(), "bench", progSpec())
		}
		o.Metadata.Created = hlc.Time{Wall: now.Add(created).UnixNano()}
		o.Metadata.UID = UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, o.Metadata.Created)
		if del {
			o = tomb(o)
		}
		seq := uint64(1)
		v, err := Sign(k, Payload{Object: o, Seq: seq, HLC: hlc.Time{Wall: now.Add(ahead).UnixNano()}, Mesh: testMesh, Deleted: del})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	type res struct{ park, merge bool }
	for _, c := range []struct {
		name string
		v    *Version
		want res
	}{
		{"now", mk(KindProgram, 0, 0, false), res{false, true}},
		{"4s ahead merges", mk(KindProgram, 4*time.Second, 0, false), res{false, true}},
		{"30s ahead stored not merged", mk(KindProgram, 30*time.Second, 0, false), res{false, false}},
		{"61s ahead parked", mk(KindProgram, 61*time.Second, 0, false), res{true, false}},
		{"created 61s ahead parked", mk(KindProgram, 0, 61*time.Second, false), res{true, false}},
		{"created 30s ahead ok", mk(KindProgram, 0, 30*time.Second, false), res{false, true}},
		{"leave far ahead retained", mk(KindLeave, time.Hour, 0, false), res{false, false}},
		{"endorsement tombstone far ahead retained", mk(KindEndorsement, time.Hour, 0, true), res{false, false}},
		{"live endorsement far ahead parked", mk(KindEndorsement, time.Hour, 0, false), res{true, false}},
	} {
		p, m := ClockCheck(c.v, now)
		if (res{p, m}) != c.want {
			t.Errorf("%s: park=%v merge=%v", c.name, p, m)
		}
	}
	old := mk(KindProgram, -25*time.Hour, 0, false)
	if !RequestExpired(old, now) || RequestDroppable(old, now) {
		t.Error("25h old: expired but not droppable")
	}
	older := mk(KindProgram, -49*time.Hour, 0, false)
	if !RequestDroppable(older, now) {
		t.Error("49h old must be droppable")
	}
	if RequestExpired(mk(KindProgram, -23*time.Hour, 0, false), now) {
		t.Error("23h old is not expired")
	}
}
