package nodekey

import (
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"testing"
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
