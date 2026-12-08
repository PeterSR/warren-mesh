// Package burrowproof is how a burrowed host proves which node key it
// holds. `warren node burrow` makes a fresh random nonce for each run and hands
// it, with its own key and the target as it named it, to the target's
// installer. The target's running warren signs them, with its mesh and its
// own key, and the installer prints the signature on one line. The burrower
// checks the signature against its own mesh, target, key and nonce, so a
// proof cannot be replayed into another run, mesh, target or burrower.
//
// The signed bytes begin with Context. Every other signature a node key
// makes begins with something else: object versions with
// "warren-object-v1" 0x00, and TLS 1.3 handshakes and the node's
// self-signed certificate with 64 spaces and a DER sequence respectively.
// So a proof is never a valid signature in another context, nor the other
// way around.
package burrowproof

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Context prefixes the signed bytes.
const Context = "warren-burrow-proof-v1\x00"

// LineTag starts the installer's proof line: `warren-burrow-proof <key> <sig>`.
const LineTag = "warren-burrow-proof"

// MaxLines is how many proof lines a burrow looks at in a target's output;
// the rest are ignored, so a hostile target cannot make it verify without
// end.
const MaxLines = 4

// Message is the signed bytes: Context, then each field with its length as
// four big-endian bytes before it.
func Message(mesh, target, inviter, nonce, key string) []byte {
	b := []byte(Context)
	for _, f := range []string{mesh, target, inviter, nonce, key} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(f)))
		b = append(b, f...)
	}
	return b
}

// Sign proves k for this run.
func Sign(k *nodekey.Key, mesh, target, inviter, nonce string) string {
	return base64.RawURLEncoding.EncodeToString(k.Sign(Message(mesh, target, inviter, nonce, k.Fingerprint())))
}

// Verify checks a proof by key for this run.
func Verify(key, sig, mesh, target, inviter, nonce string) bool {
	raw, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || object.CanonicalKey(key) != nil {
		return false
	}
	return nodekey.Verify(key, Message(mesh, target, inviter, nonce, key), raw)
}

// NewNonce is a fresh random nonce: 32 bytes in lower-case hex.
func NewNonce() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// ValidNonce reports whether s has the form NewNonce makes.
func ValidNonce(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && s == strings.ToLower(s)
}

// ValidTarget reports whether s can be a burrow target (as bootstrap takes it).
func ValidTarget(s string) bool {
	return len(s) > 0 && len(s) <= 512 && !strings.ContainsAny(s, "\x00\r\n")
}

// EncodeTarget writes a target as an installer argument: base64url, so any
// target is printable ASCII on the command line.
func EncodeTarget(target string) string { return base64.RawURLEncoding.EncodeToString([]byte(target)) }

// DecodeTarget is the reverse of EncodeTarget.
func DecodeTarget(s string) (string, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || !ValidTarget(string(b)) {
		return "", errors.New("invalid burrow target")
	}
	return string(b), nil
}

// Line is the installer's proof line.
func Line(key, sig string) string { return LineTag + " " + key + " " + sig }

// ParseLine reads a proof line in exactly the form Line writes: the tag, a
// canonical key and an ed25519 signature in base64url, one space apart.
func ParseLine(s string) (key, sig string, ok bool) {
	parts := strings.Split(s, " ")
	if len(parts) != 3 || parts[0] != LineTag || object.CanonicalKey(parts[1]) != nil {
		return "", "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(raw) != 64 {
		return "", "", false
	}
	return parts[1], parts[2], true
}
