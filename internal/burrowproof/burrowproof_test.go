package burrowproof

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

func testKey(t *testing.T) *nodekey.Key {
	t.Helper()
	k, err := nodekey.Load(filepath.Join(t.TempDir(), "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

const (
	mesh    = "abcdefghijklmnopqrstuvwxyz234567"
	target  = "admin@host.example"
	inviter = "ed25519:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

func TestProofBindsEveryField(t *testing.T) {
	k, other := testKey(t), testKey(t)
	nonce, err := NewNonce()
	if err != nil || !ValidNonce(nonce) {
		t.Fatal(err)
	}
	sig := Sign(k, mesh, target, inviter, nonce)
	if !Verify(k.Fingerprint(), sig, mesh, target, inviter, nonce) {
		t.Fatal("a good proof was refused")
	}
	earlier, _ := NewNonce()
	replay := Sign(k, mesh, target, inviter, earlier)
	for name, ok := range map[string]bool{
		"wrong nonce":      Verify(k.Fingerprint(), sig, mesh, target, inviter, earlier),
		"replayed nonce":   Verify(k.Fingerprint(), replay, mesh, target, inviter, nonce),
		"wrong mesh":       Verify(k.Fingerprint(), sig, "other-mesh", target, inviter, nonce),
		"wrong target":     Verify(k.Fingerprint(), sig, mesh, "admin@other", inviter, nonce),
		"wrong inviter":    Verify(k.Fingerprint(), sig, mesh, target, other.Fingerprint(), nonce),
		"wrong key":        Verify(other.Fingerprint(), sig, mesh, target, inviter, nonce),
		"another key sigs": Verify(k.Fingerprint(), Sign(other, mesh, target, inviter, nonce), mesh, target, inviter, nonce),
		"garbage sig":      Verify(k.Fingerprint(), "!!", mesh, target, inviter, nonce),
		"bad key":          Verify("ed25519:x", sig, mesh, target, inviter, nonce),
	} {
		if ok {
			t.Errorf("%s verified", name)
		}
	}
	// Moving bytes between fields changes the message.
	if bytes.Equal(Message("ab", "c", inviter, nonce, k.Fingerprint()), Message("a", "bc", inviter, nonce, k.Fingerprint())) {
		t.Fatal("field boundaries are not part of the message")
	}
}

// A proof and an object signature by the same key never stand in for each
// other.
func TestProofIsNotObjectSignature(t *testing.T) {
	k := testKey(t)
	nonce, _ := NewNonce()
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram,
		Metadata: object.Metadata{Scope: k.Fingerprint(), Name: "app", Created: hlc.Time{Wall: 1}, UID: object.UID(object.KindProgram, k.Fingerprint(), "app", hlc.Time{Wall: 1})}, Spec: []byte(`{"path":"/bin/true"}`)}
	v, err := object.Sign(k, object.Payload{Object: o, Seq: 1, HLC: hlc.Time{Wall: 1}, Mesh: mesh})
	if err != nil {
		t.Fatal(err)
	}
	// The object's signature, offered as a proof.
	if Verify(k.Fingerprint(), v.Envelope.Sig, mesh, target, inviter, nonce) {
		t.Fatal("an object signature verified as a proof")
	}
	// A proof's signature, put on the object's envelope.
	if v.Verify() != nil {
		t.Fatal("the object's own signature did not verify")
	}
	forged := *v
	forged.Sig, _ = base64.RawURLEncoding.DecodeString(Sign(k, mesh, target, inviter, nonce))
	if forged.Verify() == nil {
		t.Fatal("a proof verified as an object signature")
	}
	// And no message of one kind starts like the other.
	msg := Message(mesh, target, inviter, nonce, k.Fingerprint())
	if bytes.HasPrefix(msg, []byte("warren-object-v1\x00")) || !strings.HasPrefix(string(msg), Context) ||
		strings.HasPrefix("warren-object-v1\x00", Context) {
		t.Fatal("the contexts overlap")
	}
}

// Only the prover key differs: the message must still differ, so a proof
// by one key never stands for another.
func TestMessageBindsProverKey(t *testing.T) {
	k, other := testKey(t), testKey(t)
	nonce, _ := NewNonce()
	if bytes.Equal(Message(mesh, target, inviter, nonce, k.Fingerprint()), Message(mesh, target, inviter, nonce, other.Fingerprint())) {
		t.Fatal("the prover key is not part of the message")
	}
}

func TestParseLineExactForm(t *testing.T) {
	k := testKey(t)
	sig := Sign(k, mesh, target, inviter, strings.Repeat("0", 64))
	if key, s, ok := ParseLine(Line(k.Fingerprint(), sig)); !ok || key != k.Fingerprint() || s != sig {
		t.Fatal("a good line did not parse")
	}
	short := base64.RawURLEncoding.EncodeToString(make([]byte, 63))
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	other := nodekey.Fingerprint(priv.Public().(ed25519.PublicKey))
	for _, line := range []string{
		"", LineTag, " " + Line(k.Fingerprint(), sig), Line(k.Fingerprint(), sig) + " ",
		LineTag + "  " + k.Fingerprint() + " " + sig, LineTag + "\t" + k.Fingerprint() + " " + sig,
		"x" + Line(k.Fingerprint(), sig), Line("ed25519:short", sig), Line(k.Fingerprint(), short),
		Line(k.Fingerprint(), sig+"A"), Line(k.Fingerprint(), sig) + " " + other,
	} {
		if _, _, ok := ParseLine(line); ok {
			t.Errorf("%q parsed", line)
		}
	}
}

func TestTargetArgumentRoundTrips(t *testing.T) {
	for _, target := range []string{"a@b", "ünïcode@host", "-flag", "x y'z\""} {
		enc := EncodeTarget(target)
		if strings.ContainsFunc(enc, func(r rune) bool { return r < 0x21 || r > 0x7e }) {
			t.Fatalf("%q encodes to %q", target, enc)
		}
		if got, err := DecodeTarget(enc); err != nil || got != target {
			t.Fatalf("%q: %q %v", target, got, err)
		}
	}
	if _, err := DecodeTarget(EncodeTarget("a\nb")); err == nil {
		t.Fatal("a target with a newline decoded")
	}
}
