package nodekey

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadReloadsSameKey(t *testing.T) {
	p := filepath.Join(t.TempDir(), "node.key")
	a, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(p)
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", fi.Mode().Perm())
	}
	b, err := Load(p)
	if err != nil || b.Fingerprint() != a.Fingerprint() {
		t.Fatalf("reload: %v %s %s", err, a.Fingerprint(), b.Fingerprint())
	}
	if pub, err := ParseFingerprint(a.Fingerprint()); err != nil || !pub.Equal(a.Public()) {
		t.Fatal("fingerprint round trip")
	}
	os.Chmod(p, 0o644)
	if _, err := Load(p); err == nil {
		t.Fatal("a world-readable key was accepted")
	}
}

func TestSignVerify(t *testing.T) {
	k, _ := Load(filepath.Join(t.TempDir(), "k"))
	sig := k.Sign([]byte("hello"))
	if !Verify(k.Fingerprint(), []byte("hello"), sig) || Verify(k.Fingerprint(), []byte("hellO"), sig) {
		t.Fatal("verify")
	}
}

func TestTLSPeersLearnKeys(t *testing.T) {
	a, _ := Load(filepath.Join(t.TempDir(), "a"))
	b, _ := Load(filepath.Join(t.TempDir(), "b"))
	c1, c2 := net.Pipe()
	srv := tls.Server(c1, a.TLSConfig(true))
	cli := tls.Client(c2, b.TLSConfig(false))
	errc := make(chan error, 1)
	go func() { errc <- srv.Handshake() }()
	if err := cli.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	got, err := PeerKey(cli.ConnectionState())
	if err != nil || got != a.Fingerprint() {
		t.Fatalf("client saw %s %v", got, err)
	}
	got, err = PeerKey(srv.ConnectionState())
	if err != nil || got != b.Fingerprint() {
		t.Fatalf("server saw %s %v", got, err)
	}
}

// A certificate that its own key did not sign is refused in the handshake,
// although the peer proves the key in it: PeerKey relies on this check and
// does not repeat it.
func TestHandshakeRefusesACertificateNotSelfSigned(t *testing.T) {
	a, _ := Load(filepath.Join(t.TempDir(), "a"))
	_, own, _ := ed25519.GenerateKey(rand.Reader)
	_, other, _ := ed25519.GenerateKey(rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)} // testwait:ok a certificate lifetime, not a wait
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, own.Public(), other)
	if err != nil {
		t.Fatal(err)
	}
	bad := &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: []string{ALPN}, InsecureSkipVerify: true,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: own}}}
	c1, c2 := net.Pipe()
	srv := tls.Server(c1, a.TLSConfig(true))
	cli := tls.Client(c2, bad)
	errc := make(chan error, 1)
	go func() { errc <- srv.Handshake(); c1.Close() }()
	// In TLS 1.3 the client is done before the server has checked its
	// certificate; close its end so the server's alert does not block on
	// the pipe.
	_ = cli.Handshake()
	c2.Close()
	if err := <-errc; err == nil {
		t.Fatal("the server accepted a certificate its key did not sign")
	}
}

func derivedKey(t *testing.T) *Key {
	t.Helper()
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i)
	}
	k, err := New(ed25519.NewKeyFromSeed(seed))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// The literals are the design's test vector, computed outside this code.
func TestDeriveVector(t *testing.T) {
	const mesh = "abcdefghijklmnopqrstuvwxyz234567"
	okm := derivedKey(t).Derive(mesh, "wireguard-netstack", "wireguard")
	if got := hex.EncodeToString(okm); got != "21bb5f677287f1936c5402481a572cf8fc44ee25188a996436b1a5c66f8a41fa" {
		t.Fatalf("okm %s", got)
	}
	clamped := slices.Clone(okm)
	clamped[0] &= 248
	clamped[31] = clamped[31]&127 | 64
	if got := hex.EncodeToString(clamped); got != "20bb5f677287f1936c5402481a572cf8fc44ee25188a996436b1a5c66f8a417a" {
		t.Fatalf("clamped %s", got)
	}
	priv, err := ecdh.X25519().NewPrivateKey(clamped)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(priv.PublicKey().Bytes()); got != "b251e351f1cda3b47c3a1fb71677d956beb3f2c6e604e2ac084bd8484d3b9b5b" {
		t.Fatalf("public %s", got)
	}
}

func TestDeriveSeparates(t *testing.T) {
	k := derivedKey(t)
	base := k.Derive("m", "p", "wireguard")
	for name, other := range map[string][]byte{
		"program": k.Derive("m", "q", "wireguard"),
		"purpose": k.Derive("m", "p", "other"),
		"mesh":    k.Derive("n", "p", "wireguard"),
		// Length prefixes keep field boundaries apart.
		"shifted": k.Derive("mp", "", "wireguard"),
	} {
		if bytes.Equal(base, other) {
			t.Errorf("%s did not change the key", name)
		}
	}
	if !bytes.Equal(base, k.Derive("m", "p", "wireguard")) {
		t.Error("derivation is not stable")
	}
}

func TestValidPurpose(t *testing.T) {
	for _, ok := range []string{"wireguard", "a", "a1.b-c", strings.Repeat("a", 64)} {
		if err := ValidPurpose(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "1a", "-a", ".a", "A", "a_b", "a b", "a/b", strings.Repeat("a", 65)} {
		if ValidPurpose(bad) == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
