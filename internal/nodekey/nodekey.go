// Package nodekey is a node's identity: one ed25519 key pair, made on first
// start and kept in the state directory. Its public half, written as a
// fingerprint, is what other nodes know the node by. The same key signs
// records and proves the node in the TLS handshake of every channel, and
// signs burrow proofs (package burrowproof). Each of these signs bytes with
// a prefix of its own ("warren-object-v1" 0x00, the TLS 1.3 context, and
// "warren-burrow-proof-v1" 0x00), so a signature from one context is never
// valid in another; a new use of Sign must have its own prefix too.
package nodekey

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/seal"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// ALPN is the protocol both ends of a channel must agree on.
const ALPN = "warren/1"

const prefix = "ed25519:"

// Key is a node's private key.
type Key struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
	cert tls.Certificate
}

// Fingerprint writes a public key as "ed25519:<base64url, no padding>".
func Fingerprint(pub ed25519.PublicKey) string {
	return prefix + base64.RawURLEncoding.EncodeToString(pub)
}

// ParseFingerprint is the reverse of Fingerprint.
func ParseFingerprint(s string) (ed25519.PublicKey, error) {
	rest, ok := strings.CutPrefix(s, prefix)
	if !ok {
		return nil, fmt.Errorf("nodekey: %q is not an ed25519 fingerprint", s)
	}
	b, err := base64.RawURLEncoding.DecodeString(rest)
	if err != nil || len(b) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("nodekey: bad fingerprint %q", s)
	}
	return ed25519.PublicKey(b), nil
}

// Load reads the key at path, making it (mode 0600) if there is none.
func Load(path string) (*Key, error) {
	b, err := fsutil.ReadSmallFollow(path, 64<<10)
	if errors.Is(err, os.ErrNotExist) {
		_, priv, gerr := ed25519.GenerateKey(rand.Reader)
		if gerr != nil {
			return nil, gerr
		}
		der, merr := x509.MarshalPKCS8PrivateKey(priv)
		if merr != nil {
			return nil, merr
		}
		out := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
		if werr := fsutil.WriteNoClobber(path, out, 0o600); werr != nil {
			return nil, fmt.Errorf("nodekey: write %s: %w", path, werr)
		}
		return New(priv)
	}
	if err != nil {
		return nil, err
	}
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("nodekey: %s is readable by others (mode %v)", path, fi.Mode().Perm())
	}
	blk, _ := pem.Decode(b)
	if blk == nil || blk.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("nodekey: %s is not a PEM private key", path)
	}
	k, err := x509.ParsePKCS8PrivateKey(blk.Bytes)
	if err != nil {
		return nil, fmt.Errorf("nodekey: %s: %w", path, err)
	}
	priv, ok := k.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("nodekey: %s is not an ed25519 key", path)
	}
	return New(priv)
}

// New wraps a private key and makes its self-signed TLS certificate.
func New(priv ed25519.PrivateKey) (*Key, error) {
	pub := priv.Public().(ed25519.PublicKey)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: Fingerprint(pub)},
		NotBefore:    time.Unix(0, 0),
		NotAfter:     time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		return nil, err
	}
	return &Key{priv: priv, pub: pub, cert: tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}}, nil
}

// Public is the public key.
func (k *Key) Public() ed25519.PublicKey { return k.pub }

// Fingerprint is the public key as a fingerprint.
func (k *Key) Fingerprint() string { return Fingerprint(k.pub) }

// Sign signs b.
func (k *Key) Sign(b []byte) []byte { return ed25519.Sign(k.priv, b) }

// X25519 is the node's X25519 private key, derived from the ed25519 seed:
// the key Secrets are sealed to.
func (k *Key) X25519() (*ecdh.PrivateKey, error) {
	seed := k.priv.Seed()
	defer seal.Zero(seed)
	return seal.PrivateKey(seed)
}

// DeriveSalt separates program key derivation from every other use of the
// node key's seed.
const DeriveSalt = "warren-program-key/v1"

// ErrPurpose is a derivation purpose that is not 1 to 64 bytes of [a-z0-9.-]
// starting with a letter.
var ErrPurpose = errors.New("nodekey: purpose must be 1 to 64 bytes of a-z, 0-9, '.' and '-', starting with a letter")

// ValidPurpose checks a derivation purpose.
func ValidPurpose(purpose string) error {
	if purpose == "" || len(purpose) > 64 || purpose[0] < 'a' || purpose[0] > 'z' {
		return ErrPurpose
	}
	for i := 0; i < len(purpose); i++ {
		c := purpose[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '.' && c != '-' {
			return ErrPurpose
		}
	}
	return nil
}

// Derive is a 32-byte key for one program and purpose in one mesh, made with
// HKDF-SHA256 from the ed25519 seed. The same key, mesh id, program and
// purpose always give the same bytes; nothing from which the seed could be
// recovered leaves. The caller owns the result and should zero it after use.
func (k *Key) Derive(mesh, program, purpose string) []byte {
	seed := k.priv.Seed()
	defer seal.Zero(seed)
	var info []byte
	for _, part := range []string{mesh, program, purpose} {
		info = binary.BigEndian.AppendUint32(info, uint32(len(part)))
		info = append(info, part...)
	}
	out, err := hkdf.Key(sha256.New, seed, []byte(DeriveSalt), string(info), 32)
	if err != nil {
		panic(err) // unreachable: 32 bytes is far below the HKDF limit
	}
	return out
}

// Verify checks sig over b against the key with fingerprint fp.
func Verify(fp string, b, sig []byte) bool {
	pub, err := ParseFingerprint(fp)
	if err != nil {
		return false
	}
	return ed25519.Verify(pub, b, sig)
}

// TLSConfig is the configuration for one end of a channel. Each side sends
// its self-signed certificate and accepts any ed25519 certificate: who the
// key belongs to is decided afterwards, from the member list, with PeerKey.
func (k *Key) TLSConfig(server bool) *tls.Config {
	c := &tls.Config{
		MinVersion:            tls.VersionTLS13,
		Certificates:          []tls.Certificate{k.cert},
		NextProtos:            []string{ALPN},
		InsecureSkipVerify:    true, // no CA: the key is checked against the member list
		VerifyPeerCertificate: verifyEd25519,
		// PeerKey and the member check run on a full handshake on every
		// channel: a resumed TLS session skips VerifyPeerCertificate.
		// Resumption is off, so a Config that is ever reused or cached
		// cannot resume (a fresh Config per channel only happens to).
		SessionTicketsDisabled: true,
	}
	if server {
		c.ClientAuth = tls.RequireAnyClientCert
	}
	return c
}

func verifyEd25519(raw [][]byte, _ [][]*x509.Certificate) error {
	if len(raw) != 1 {
		return errors.New("nodekey: expected exactly one certificate")
	}
	_, err := peerKey(raw[0])
	return err
}

func peerKey(der []byte) (ed25519.PublicKey, error) {
	c, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	pub, ok := c.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("nodekey: peer certificate is not ed25519")
	}
	if err := c.CheckSignature(c.SignatureAlgorithm, c.RawTBSCertificate, c.Signature); err != nil {
		return nil, fmt.Errorf("nodekey: peer certificate not self-signed: %w", err)
	}
	return pub, nil
}

// PeerKey is the fingerprint of the key the other end proved in the TLS
// handshake. The connection must have used TLSConfig, whose
// VerifyPeerCertificate already checked the certificate during the
// handshake; PeerKey only reads the key from it rather than check its
// signature a second time on every channel.
func PeerKey(st tls.ConnectionState) (string, error) {
	if st.NegotiatedProtocol != ALPN {
		return "", fmt.Errorf("nodekey: peer did not agree on %s", ALPN)
	}
	if len(st.PeerCertificates) != 1 {
		return "", errors.New("nodekey: no peer certificate")
	}
	pub, ok := st.PeerCertificates[0].PublicKey.(ed25519.PublicKey)
	if !ok {
		return "", errors.New("nodekey: peer certificate is not ed25519")
	}
	return Fingerprint(pub), nil
}
