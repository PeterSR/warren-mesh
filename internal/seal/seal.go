// Package seal is the cryptography of Secrets: the X25519 key
// every node derives from its ed25519 key, sealing a Secret's data key to a
// recipient node with HPKE (RFC 9180), and encrypting each value under that
// data key with AES-256-GCM.
//
// Everything a ciphertext belongs to is bound into it: the HPKE info of a
// sealed data key holds the mesh id, the Secret's uid, its epoch and the
// recipient's key; the AAD of a value holds the mesh id, the uid, the epoch
// and the value's name. A sealed key moved to another recipient, Secret,
// epoch or mesh, or a value moved to another name, does not open.
//
// The package holds no state and never logs. Callers zero the data keys and
// plaintexts they get back with Zero once they are done with them.
package seal

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hpke"
	"crypto/rand"
	"crypto/sha512"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Encodings and sizes.
const (
	// SealPrefix starts a data key sealed to one recipient:
	// "hpke1:" + base64url(enc | ciphertext).
	SealPrefix = "hpke1:"
	// ValuePrefix starts an encrypted value: "aesgcm1:" + base64url(nonce |
	// ciphertext).
	ValuePrefix = "aesgcm1:"
	// EpochBytes is the length of an epoch; KeyBytes of a data key.
	EpochBytes = 16
	KeyBytes   = 32
	nonceBytes = 12
	encBytes   = 32 // an X25519 public key
	tagBytes   = 16
)

var (
	// ErrKey is a public key that is malformed, not canonical, not on the
	// curve, or of small order.
	ErrKey = errors.New("seal: unusable public key")
	// ErrOpen is a sealed key or value that does not open: wrong recipient,
	// wrong binding, or tampered.
	ErrOpen = errors.New("seal: does not open")
)

var b64 = base64.RawURLEncoding.Strict()

// ---- keys ----

var (
	fieldP = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 255), big.NewInt(19))
	// edD is the Edwards curve constant d = -121665/121666 mod p.
	edD = func() *big.Int {
		d := new(big.Int).ModInverse(big.NewInt(121666), fieldP)
		d.Mul(d, big.NewInt(-121665))
		return d.Mod(d, fieldP)
	}()
	// smallOrderU are the u coordinates of Curve25519's points of small
	// order (the images of the eight torsion points of edwards25519, plus
	// p-1, which no Edwards point maps to but which is refused anyway).
	smallOrderU = func() map[string]bool {
		out := map[string]bool{}
		for _, s := range []string{
			"0", "1",
			"325606250916557431795983626356110631294008115727848805560023387167927233504",
			"39382357235489614581723060781553021112529911719440698176882885853963445705823",
		} {
			n, _ := new(big.Int).SetString(s, 10)
			out[string(leBytes(n))] = true
		}
		out[string(leBytes(new(big.Int).Sub(fieldP, big.NewInt(1))))] = true
		return out
	}()
)

// leBytes writes n (0 <= n < 2^256) as 32 little-endian bytes.
func leBytes(n *big.Int) []byte {
	be := n.FillBytes(make([]byte, 32))
	for i, j := 0, 31; i < j; i, j = i+1, j-1 {
		be[i], be[j] = be[j], be[i]
	}
	return be
}

func fromLE(b []byte) *big.Int {
	be := make([]byte, len(b))
	for i := range b {
		be[len(b)-1-i] = b[i]
	}
	return new(big.Int).SetBytes(be)
}

// montgomeryU is the birational map from an encoded edwards25519 point to
// the u coordinate of Curve25519, u = (1+y)/(1-y), with the decoding rules of
// RFC 8032 5.1.3: y must be below p, the point must be on the curve, and x = 0
// must not carry a set sign bit. It does not refuse small-order results.
func montgomeryU(pub []byte) ([]byte, error) {
	if len(pub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: %d bytes, want %d", ErrKey, len(pub), ed25519.PublicKeySize)
	}
	enc := make([]byte, 32)
	copy(enc, pub)
	sign := enc[31] >> 7
	enc[31] &= 0x7f
	y := fromLE(enc)
	if y.Cmp(fieldP) >= 0 {
		return nil, fmt.Errorf("%w: y is not canonical", ErrKey)
	}
	one := big.NewInt(1)
	if y.Cmp(one) == 0 {
		return nil, fmt.Errorf("%w: the identity point", ErrKey)
	}
	// x^2 = (y^2 - 1) / (d y^2 + 1).
	y2 := new(big.Int).Mul(y, y)
	y2.Mod(y2, fieldP)
	num := new(big.Int).Sub(y2, one)
	num.Mod(num, fieldP)
	den := new(big.Int).Mul(edD, y2)
	den.Add(den, one)
	den.Mod(den, fieldP)
	inv := new(big.Int).ModInverse(den, fieldP)
	if inv == nil {
		return nil, fmt.Errorf("%w: not on the curve", ErrKey)
	}
	x2 := num.Mul(num, inv)
	x2.Mod(x2, fieldP)
	if x2.Sign() != 0 && big.Jacobi(x2, fieldP) != 1 {
		return nil, fmt.Errorf("%w: not on the curve", ErrKey)
	}
	if x2.Sign() == 0 && sign == 1 {
		return nil, fmt.Errorf("%w: x is zero with the sign bit set", ErrKey)
	}
	// u = (1 + y) / (1 - y); 1 - y is not zero since y != 1.
	a := new(big.Int).Add(one, y)
	b := new(big.Int).Sub(one, y)
	b.Mod(b, fieldP)
	b.ModInverse(b, fieldP)
	u := a.Mul(a, b)
	u.Mod(u, fieldP)
	return leBytes(u), nil
}

// PublicKey is the X25519 public key of an ed25519 public key. Malformed,
// non-canonical and small-order keys are refused with ErrKey.
func PublicKey(pub ed25519.PublicKey) (*ecdh.PublicKey, error) {
	u, err := montgomeryU(pub)
	if err != nil {
		return nil, err
	}
	if smallOrderU[string(u)] {
		return nil, fmt.Errorf("%w: small order", ErrKey)
	}
	return ecdh.X25519().NewPublicKey(u)
}

// PublicKeyOf is PublicKey of a key fingerprint ("ed25519:<base64url>").
func PublicKeyOf(fingerprint string) (*ecdh.PublicKey, error) {
	rest, ok := strings.CutPrefix(fingerprint, "ed25519:")
	if !ok {
		return nil, fmt.Errorf("%w: not an ed25519 fingerprint", ErrKey)
	}
	raw, err := b64.DecodeString(rest)
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: bad fingerprint", ErrKey)
	}
	return PublicKey(raw)
}

// PrivateKey is the X25519 private key of an ed25519 seed: the clamped first
// half of SHA-512(seed), the scalar ed25519 itself signs with, so its public
// key is PublicKey of the seed's ed25519 public key.
func PrivateKey(seed []byte) (*ecdh.PrivateKey, error) {
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("seal: seed is %d bytes, want %d", len(seed), ed25519.SeedSize)
	}
	h := sha512.Sum512(seed)
	defer Zero(h[:])
	h[0] &= 248
	h[31] &= 127
	h[31] |= 64
	return ecdh.X25519().NewPrivateKey(h[:32])
}

// ---- binding ----

// Binding is what a Secret's ciphertexts are bound to: the mesh id, the
// Secret's uid and its epoch.
type Binding struct {
	Mesh  string
	UID   string
	Epoch []byte
}

func lengthPrefixed(fields ...[]byte) []byte {
	n := 0
	for _, f := range fields {
		n += 4 + len(f)
	}
	out := make([]byte, 0, n)
	for _, f := range fields {
		out = binary.BigEndian.AppendUint32(out, uint32(len(f)))
		out = append(out, f...)
	}
	return out
}

func (b Binding) check() error {
	if b.Mesh == "" || b.UID == "" || len(b.Epoch) != EpochBytes {
		return errors.New("seal: binding needs a mesh id, a uid and a 16-byte epoch")
	}
	return nil
}

// Info is the HPKE info of the data key sealed to recipient (a key
// fingerprint): length-prefixed mesh id, uid, epoch and recipient.
func (b Binding) Info(recipient string) []byte {
	return lengthPrefixed([]byte(b.Mesh), []byte(b.UID), b.Epoch, []byte(recipient))
}

// AAD is the AES-GCM additional data of the value called name:
// length-prefixed mesh id, uid, epoch and value name.
func (b Binding) AAD(name string) []byte {
	return lengthPrefixed([]byte(b.Mesh), []byte(b.UID), b.Epoch, []byte(name))
}

// ---- data keys ----

var (
	kdf  = hpke.HKDFSHA256()
	aead = hpke.AES256GCM()
)

// NewEpoch returns a fresh random epoch; NewKey a fresh data key.
func NewEpoch() []byte { return random(EpochBytes) }
func NewKey() []byte   { return random(KeyBytes) }

func random(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand does not fail
	}
	return b
}

// SealKey seals the data key to recipient (a key fingerprint) with HPKE base
// mode, DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, AES-256-GCM and empty AAD.
func SealKey(b Binding, recipient string, key []byte) (string, error) {
	if err := b.check(); err != nil {
		return "", err
	}
	if len(key) != KeyBytes {
		return "", errors.New("seal: a data key is 32 bytes")
	}
	pub, err := PublicKeyOf(recipient)
	if err != nil {
		return "", err
	}
	pk, err := hpke.NewDHKEMPublicKey(pub)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrKey, err)
	}
	out, err := hpke.Seal(pk, kdf, aead, b.Info(recipient), key)
	if err != nil {
		return "", err
	}
	return SealPrefix + b64.EncodeToString(out), nil
}

// OpenKey opens a data key sealed to self (this node's key fingerprint)
// with priv, this node's X25519 private key.
func OpenKey(b Binding, self string, priv *ecdh.PrivateKey, sealed string) ([]byte, error) {
	if err := b.check(); err != nil {
		return nil, err
	}
	rest, ok := strings.CutPrefix(sealed, SealPrefix)
	if !ok {
		return nil, fmt.Errorf("%w: not %s", ErrOpen, SealPrefix)
	}
	raw, err := b64.DecodeString(rest)
	if err != nil || len(raw) != encBytes+KeyBytes+tagBytes {
		return nil, fmt.Errorf("%w: malformed", ErrOpen)
	}
	sk, err := hpke.NewDHKEMPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	key, err := hpke.Open(sk, kdf, aead, b.Info(self), raw)
	if err != nil || len(key) != KeyBytes {
		Zero(key)
		return nil, ErrOpen
	}
	return key, nil
}

// ---- values ----

func gcm(key []byte) (cipher.AEAD, error) {
	if len(key) != KeyBytes {
		return nil, errors.New("seal: a data key is 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// EncryptValue encrypts the value called name under the data key, with a
// fresh random nonce.
func EncryptValue(b Binding, key []byte, name string, plain []byte) (string, error) {
	return encryptValue(b, key, name, plain, random(nonceBytes))
}

func encryptValue(b Binding, key []byte, name string, plain, nonce []byte) (string, error) {
	if err := b.check(); err != nil {
		return "", err
	}
	g, err := gcm(key)
	if err != nil {
		return "", err
	}
	out := g.Seal(nonce, nonce, plain, b.AAD(name))
	return ValuePrefix + b64.EncodeToString(out), nil
}

// DecryptValue decrypts the value called name.
func DecryptValue(b Binding, key []byte, name, enc string) ([]byte, error) {
	if err := b.check(); err != nil {
		return nil, err
	}
	rest, ok := strings.CutPrefix(enc, ValuePrefix)
	if !ok {
		return nil, fmt.Errorf("%w: not %s", ErrOpen, ValuePrefix)
	}
	raw, err := b64.DecodeString(rest)
	if err != nil || len(raw) < nonceBytes+tagBytes {
		return nil, fmt.Errorf("%w: malformed", ErrOpen)
	}
	g, err := gcm(key)
	if err != nil {
		return nil, err
	}
	plain, err := g.Open(nil, raw[:nonceBytes], raw[nonceBytes:], b.AAD(name))
	if err != nil {
		return nil, ErrOpen
	}
	return plain, nil
}

// Zero overwrites b with zeros.
func Zero(b []byte) { clear(b) }
