package nodekey

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"os"
	"path/filepath"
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
