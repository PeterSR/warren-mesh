package seal

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hpke"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"math/big"
	"strings"
	"testing"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fingerprint(pub []byte) string {
	return "ed25519:" + base64.RawURLEncoding.EncodeToString(pub)
}

// The conversion vectors were computed outside Go: the ed25519 public key and
// the X25519 key pair of the clamped SHA-512(seed) by OpenSSL (through
// Python's cryptography). The second is also libsodium's ed25519_convert
// test vector. The public key reached through the birational map must equal
// the one reached through the private scalar.
var conversions = []struct{ seed, ed, xsk, xpk string }{
	{ // RFC 8032 7.1 test 1
		"9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
		"d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
		"307c83864f2833cb427a2ef1c00a013cfdff2768d980c0a3a520f006904de94f",
		"d85e07ec22b0ad881537c2f44d662d1a143cf830c57aca4305d85c7a90f6b62e",
	},
	{ // libsodium test/default/ed25519_convert
		"421151a459faeade3d247115f94aedae42318124095afabe4d1451a559faedee",
		"b5076a8474a832daee4dd5b4040983b6623b5f344aca57d4d6ee4baf3f259e6e",
		"8052030376d47112be7f73ed7a019293dd12ad910b654455798b4667d73de166",
		"f1814f0e8ff1043d8a44d25babff3cedcae6c22c3edaa48f857ae70de2baae50",
	},
	{
		"c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7",
		"fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025",
		"909a8b755ed902849023a55b15c23d11ba4d7f4ec5c2f51b1325a181991ea95c",
		"cbb22fc9f790bd3eba9b84680c157ca4950a9894362601701f89c3c4d9fda23a",
	},
}

func TestKeyConversionVectors(t *testing.T) {
	for _, c := range conversions {
		seed := unhex(t, c.seed)
		ed := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
		if hex.EncodeToString(ed) != c.ed {
			t.Fatalf("ed25519 public key of %s: %x", c.seed, ed)
		}
		pub, err := PublicKey(ed)
		if err != nil {
			t.Fatal(err)
		}
		if got := hex.EncodeToString(pub.Bytes()); got != c.xpk {
			t.Errorf("X25519 public of %s: %s, want %s", c.ed, got, c.xpk)
		}
		priv, err := PrivateKey(seed)
		if err != nil {
			t.Fatal(err)
		}
		if got := hex.EncodeToString(priv.Bytes()); got != c.xsk {
			t.Errorf("X25519 private of %s: %s, want %s", c.seed, got, c.xsk)
		}
		if !priv.PublicKey().Equal(pub) {
			t.Errorf("the private key of %s does not belong to the converted public key", c.seed)
		}
		if fp, err := PublicKeyOf(fingerprint(ed)); err != nil || !fp.Equal(pub) {
			t.Errorf("PublicKeyOf: %v", err)
		}
	}
}

// Random keys: the two routes always meet.
func TestKeyConversionAgreesWithScalar(t *testing.T) {
	for range 200 {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		xp, err := PublicKey(pub)
		if err != nil {
			t.Fatal(err)
		}
		xs, err := PrivateKey(priv.Seed())
		if err != nil {
			t.Fatal(err)
		}
		if !xs.PublicKey().Equal(xp) {
			t.Fatalf("conversion disagrees for %x", pub)
		}
	}
}

// The eight small-order points of edwards25519 (RFC 8032 encodings).
var smallOrder = []string{
	"0100000000000000000000000000000000000000000000000000000000000000", // identity
	"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", // order 2
	"0000000000000000000000000000000000000000000000000000000000000000", // order 4
	"0000000000000000000000000000000000000000000000000000000000000080", // order 4
	"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05", // order 8
	"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85",
	"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
	"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
}

func TestSmallOrderKeysAreRefused(t *testing.T) {
	scalar := make([]byte, 32)
	scalar[0] = 9
	priv, err := ecdh.X25519().NewPrivateKey(scalar)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range smallOrder {
		raw := unhex(t, s)
		if _, err := PublicKey(raw); !errors.Is(err, ErrKey) {
			t.Errorf("%s: %v, want ErrKey", s, err)
		}
		// Independently of the list: each one maps to a u that X25519 turns
		// into the all-zero secret (the identity has no image at all).
		u, err := montgomeryU(raw)
		if err != nil {
			continue
		}
		pub, err := ecdh.X25519().NewPublicKey(u)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := priv.ECDH(pub); err == nil {
			t.Errorf("%s maps to u=%x, which is not of small order", s, u)
		}
	}
	// Every u in the list really is of small order (p-1 is refused by
	// X25519 too, though no Edwards point maps to it).
	for u := range smallOrderU {
		pub, err := ecdh.X25519().NewPublicKey([]byte(u))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := priv.ECDH(pub); err == nil {
			t.Errorf("u=%x in the list is not of small order", u)
		}
	}
}

func TestMalformedKeysAreRefused(t *testing.T) {
	p := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 255), big.NewInt(19))
	plus := func(n int64) []byte { return leBytes(new(big.Int).Add(p, big.NewInt(n))) }
	good := unhex(t, conversions[0].ed)
	cases := map[string][]byte{
		"empty":     nil,
		"31 bytes":  good[:31],
		"33 bytes":  append(append([]byte{}, good...), 0),
		"y = p":     plus(0), // non-canonical 0
		"y = p + 1": plus(1), // non-canonical identity
		"y = p + 3": plus(3), // non-canonical
		"all ones":  bytes.Repeat([]byte{0xff}, 32),
		// y = 2 is not on the curve: (4-1)/(4d+1) is not a square.
		"not on the curve": leBytes(big.NewInt(2)),
	}
	// y = 2^255 - 20 (= p - 1) with the sign bit: x = 0, so the sign bit
	// makes the encoding non-canonical.
	neg := leBytes(new(big.Int).Sub(p, big.NewInt(1)))
	neg[31] |= 0x80
	cases["x = 0 with sign"] = neg
	for name, raw := range cases {
		if _, err := PublicKey(raw); !errors.Is(err, ErrKey) {
			t.Errorf("%s: %v, want ErrKey", name, err)
		}
	}
	if _, err := montgomeryU(leBytes(big.NewInt(2))); err == nil {
		t.Error("y = 2 decodes")
	}
	for _, fp := range []string{"", "ed25519:", "ed25519:AAAA", "x25519:" + base64.RawURLEncoding.EncodeToString(good), "ed25519:" + base64.RawURLEncoding.EncodeToString(good) + "="} {
		if _, err := PublicKeyOf(fp); !errors.Is(err, ErrKey) {
			t.Errorf("fingerprint %q: %v", fp, err)
		}
	}
	if _, err := PrivateKey(make([]byte, 31)); err == nil {
		t.Error("a short seed gives a key")
	}
}

// RFC 9180 A.1: DeriveKeyPair(ikmE) of DHKEM(X25519, HKDF-SHA256). OpenSSL
// gives the same public key.
func TestHPKEDeriveKeyPairVector(t *testing.T) {
	k, err := hpke.DHKEM(ecdh.X25519()).DeriveKeyPair(unhex(t, "7268600d403fce431561aef583ee1613527cff655c1343f29812e66706df3234"))
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(k.PublicKey().Bytes()); got != "37fda3567bdbd628e88668c3c8d7e97d1d1253b6d4ea6d44c150f741f1bf4431" {
		t.Fatalf("pkEm %s", got)
	}
}

// A fixed end-to-end vector made outside Go: OpenSSL 3.5 sealed the data key
// (HPKE base mode, X25519/HKDF-SHA256/AES-256-GCM, ikmE from RFC 9180 A.1)
// to the X25519 key of the libsodium seed with this package's info, and
// Python's AESGCM encrypted one value with this package's AAD.
var fixed = struct {
	mesh, uid, info, sealed, value, plain string
	epoch, key                            []byte
}{
	mesh:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	uid:    "q7k2f9q7k2f9q7k2f9q7k2f9q7k2f9q7",
	info:   "0000002061616161616161616161616161616161616161616161616161616161616161610000002071376b32663971376b32663971376b32663971376b32663971376b326639713700000010000102030405060708090a0b0c0d0e0f00000033656432353531393a745164716848536f4d7472755464573042416d44746d4937587a524b796c66553175354c727a386c6e6d34",
	sealed: "hpke1:N_2jVnvb1ijohmjDyNfpfR0SU7bU6m1EwVD3QfG_RDFg-gtR9LW3cG2tWfG9QwdzX1rW5gn978zGf4Y37JYFX3CqAab3FAcRVSLPVNSdKCE",
	value:  "aesgcm1:QEFCQ0RFRkdISUpLqiHT9TUE9ys7QXBG6j5xEzPp8uyRYNe_HY3jbxKOl4AzsM8h3Lc1Z9U8WT-xmg",
	plain:  "hunter2 is not a good password",
	epoch:  []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
	key: func() []byte {
		k := make([]byte, 32)
		for i := range k {
			k[i] = byte(0x20 + i)
		}
		return k
	}(),
}

type node struct {
	fp   string
	priv *ecdh.PrivateKey
}

func fixedNode(t *testing.T, seedHex string) node {
	t.Helper()
	seed := unhex(t, seedHex)
	priv, err := PrivateKey(seed)
	if err != nil {
		t.Fatal(err)
	}
	return node{fingerprint(ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)), priv}
}

func newNode(t *testing.T) node {
	t.Helper()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	x, err := PrivateKey(priv.Seed())
	if err != nil {
		t.Fatal(err)
	}
	return node{fingerprint(pub), x}
}

func TestFixedEndToEndVector(t *testing.T) {
	n := fixedNode(t, conversions[1].seed)
	b := Binding{Mesh: fixed.mesh, UID: fixed.uid, Epoch: fixed.epoch}
	if got := hex.EncodeToString(b.Info(n.fp)); got != fixed.info {
		t.Fatalf("info %s", got)
	}
	key, err := OpenKey(b, n.fp, n.priv, fixed.sealed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(key, fixed.key) {
		t.Fatalf("data key %x", key)
	}
	plain, err := DecryptValue(b, key, "password", fixed.value)
	if err != nil || string(plain) != fixed.plain {
		t.Fatalf("value %q, %v", plain, err)
	}
	// The same value encrypted here with the same nonce is the same string.
	enc, err := encryptValue(b, key, "password", []byte(fixed.plain), []byte{0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b})
	if err != nil || enc != fixed.value {
		t.Fatalf("encrypt: %s, %v", enc, err)
	}
	// Another node's key does not open it.
	other := fixedNode(t, conversions[0].seed)
	if _, err := OpenKey(b, n.fp, other.priv, fixed.sealed); !errors.Is(err, ErrOpen) {
		t.Errorf("another private key: %v", err)
	}
}

func TestRoundTrip(t *testing.T) {
	n := newNode(t)
	b := Binding{Mesh: fixed.mesh, UID: fixed.uid, Epoch: NewEpoch()}
	key := NewKey()
	s, err := SealKey(b, n.fp, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenKey(b, n.fp, n.priv, s)
	if err != nil || !bytes.Equal(got, key) {
		t.Fatalf("open: %v", err)
	}
	s2, _ := SealKey(b, n.fp, key)
	if s == s2 {
		t.Error("two seals of one key are equal: the ephemeral key is not fresh")
	}
	v1, _ := EncryptValue(b, key, "a", []byte("x"))
	v2, _ := EncryptValue(b, key, "a", []byte("x"))
	if v1 == v2 {
		t.Error("two encryptions of one value are equal: the nonce is not fresh")
	}
	if p, err := DecryptValue(b, key, "a", v1); err != nil || string(p) != "x" {
		t.Errorf("decrypt: %q %v", p, err)
	}
	if v, err := EncryptValue(b, key, "empty", nil); err != nil {
		t.Fatal(err)
	} else if p, err := DecryptValue(b, key, "empty", v); err != nil || len(p) != 0 {
		t.Errorf("empty value: %q %v", p, err)
	}
}

// A sealed key or value moved to another node, Secret, epoch, mesh or value
// name does not open.
func TestSubstitutionIsRefused(t *testing.T) {
	a, bnode := newNode(t), newNode(t)
	base := Binding{Mesh: fixed.mesh, UID: fixed.uid, Epoch: NewEpoch()}
	key := NewKey()
	forA, err := SealKey(base, a.fp, key)
	if err != nil {
		t.Fatal(err)
	}
	// Node A's sealed key, offered to B (B's own key and identity).
	if _, err := OpenKey(base, bnode.fp, bnode.priv, forA); !errors.Is(err, ErrOpen) {
		t.Errorf("A's blob opened by B: %v", err)
	}
	// B claiming to be A in the info still lacks A's private key.
	if _, err := OpenKey(base, a.fp, bnode.priv, forA); !errors.Is(err, ErrOpen) {
		t.Errorf("A's blob opened with B's key: %v", err)
	}
	// A opening its blob as though it were sealed to B's identity.
	if _, err := OpenKey(base, bnode.fp, a.priv, forA); !errors.Is(err, ErrOpen) {
		t.Errorf("A's blob opened under B's identity: %v", err)
	}
	other := func(f func(*Binding)) Binding {
		b := base
		b.Epoch = append([]byte{}, base.Epoch...)
		f(&b)
		return b
	}
	moved := map[string]Binding{
		"mesh":  other(func(b *Binding) { b.Mesh = strings.Repeat("b", 32) }),
		"uid":   other(func(b *Binding) { b.UID = strings.Repeat("c", 32) }),
		"epoch": other(func(b *Binding) { b.Epoch[0] ^= 1 }),
	}
	value, err := EncryptValue(base, key, "password", []byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range moved {
		if _, err := OpenKey(b, a.fp, a.priv, forA); !errors.Is(err, ErrOpen) {
			t.Errorf("sealed key under another %s: %v", name, err)
		}
		if _, err := DecryptValue(b, key, "password", value); !errors.Is(err, ErrOpen) {
			t.Errorf("value under another %s: %v", name, err)
		}
	}
	if _, err := DecryptValue(base, key, "token", value); !errors.Is(err, ErrOpen) {
		t.Errorf("value under another name: %v", err)
	}
	// The length prefixes keep field boundaries: moving bytes between the
	// mesh id and the uid changes the binding.
	shifted := Binding{Mesh: base.Mesh + "q", UID: base.UID[1:], Epoch: base.Epoch}
	if bytes.Equal(shifted.Info(a.fp), base.Info(a.fp)) {
		t.Error("shifted fields give the same info")
	}
	// Tampering with any byte of the sealed key or the value is detected.
	raw, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(forA, SealPrefix))
	for i := range raw {
		c := append([]byte{}, raw...)
		c[i] ^= 0x01
		if _, err := OpenKey(base, a.fp, a.priv, SealPrefix+base64.RawURLEncoding.EncodeToString(c)); err == nil {
			t.Fatalf("flipping byte %d of the sealed key still opens", i)
		}
	}
	vraw, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(value, ValuePrefix))
	for i := range vraw {
		c := append([]byte{}, vraw...)
		c[i] ^= 0x80
		if _, err := DecryptValue(base, key, "password", ValuePrefix+base64.RawURLEncoding.EncodeToString(c)); err == nil {
			t.Fatalf("flipping byte %d of the value still decrypts", i)
		}
	}
}

func TestMalformedCiphertextsAreRefused(t *testing.T) {
	a := newNode(t)
	b := Binding{Mesh: fixed.mesh, UID: fixed.uid, Epoch: NewEpoch()}
	key := NewKey()
	s, _ := SealKey(b, a.fp, key)
	for _, bad := range []string{"", "hpke1:", "hpke2:" + strings.TrimPrefix(s, SealPrefix), s[:len(s)-2], s + "AA", s + "=", "hpke1:!!!!"} {
		if _, err := OpenKey(b, a.fp, a.priv, bad); !errors.Is(err, ErrOpen) {
			t.Errorf("sealed %q: %v", bad, err)
		}
	}
	// An enc that is a small-order point (all zeros) is refused.
	zero := make([]byte, encBytes+KeyBytes+tagBytes)
	if _, err := OpenKey(b, a.fp, a.priv, SealPrefix+base64.RawURLEncoding.EncodeToString(zero)); err == nil {
		t.Error("an all-zero enc opens")
	}
	for _, bad := range []string{"", "aesgcm1:", "aesgcm1:AAAA", "aesgcm2:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"} {
		if _, err := DecryptValue(b, key, "x", bad); !errors.Is(err, ErrOpen) {
			t.Errorf("value %q: %v", bad, err)
		}
	}
	if _, err := SealKey(Binding{Mesh: "m", UID: "u", Epoch: []byte{1}}, a.fp, key); err == nil {
		t.Error("a short epoch seals")
	}
	if _, err := SealKey(b, a.fp, key[:16]); err == nil {
		t.Error("a short data key seals")
	}
	if _, err := SealKey(b, "ed25519:"+base64.RawURLEncoding.EncodeToString(unhex(t, smallOrder[4])), key); !errors.Is(err, ErrKey) {
		t.Errorf("sealing to a small-order key: %v", err)
	}
}
