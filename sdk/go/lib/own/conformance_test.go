package own

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func tcpPair(t testing.TB) (a, b net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	return a, b
}

// tlsConfigs are a server's and a client's configurations for a throwaway
// certificate.
func tlsConfigs(t testing.TB) (server, client *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "own.test"},
		DNSNames:     []string{"own.test"},
		NotBefore:    time.Now().Add(-time.Hour), // testwait:ok a certificate's validity window, not a wait
		NotAfter:     time.Now().Add(time.Hour),  // testwait:ok a certificate's validity window, not a wait
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}},
		&tls.Config{RootCAs: pool, ServerName: "own.test"}
}

func interrupt(c net.Conn) { c.(*Conn).Interrupt() }

func TestConformance(t *testing.T) {
	conntest.Conformance(t, conntest.Pair{
		Name: "own over unix", HalfClose: true, WakesBlocking: true, Interrupt: interrupt,
		New: func(t testing.TB) (net.Conn, net.Conn) {
			a, b := conntest.SocketPair(t)
			return Wrap(a), b
		},
	})
	conntest.Conformance(t, conntest.Pair{
		Name: "own over tcp", HalfClose: true, WakesBlocking: true, Interrupt: interrupt,
		New: func(t testing.TB) (net.Conn, net.Conn) {
			a, b := tcpPair(t)
			return Wrap(a), b
		},
	})
	conntest.Conformance(t, conntest.Pair{
		Name: "own over net.Pipe", Interrupt: interrupt,
		New: func(testing.TB) (net.Conn, net.Conn) {
			a, b := net.Pipe()
			return Wrap(a), b
		},
	})
	const prefix = "put back by Unread"
	conntest.Conformance(t, conntest.Pair{
		Name: "own with Unread bytes", HalfClose: true, WakesBlocking: true, Interrupt: interrupt, Prefix: prefix,
		New: func(t testing.TB) (net.Conn, net.Conn) {
			a, b := conntest.SocketPair(t)
			if _, err := b.Write([]byte(prefix)); err != nil {
				t.Fatal(err)
			}
			c := Wrap(a)
			br := bufio.NewReader(c)
			if _, err := br.Peek(len(prefix)); err != nil {
				t.Fatal(err)
			}
			c.Unread(br)
			if c.Buffered() != len(prefix) {
				t.Fatalf("Buffered = %d", c.Buffered())
			}
			return c, b
		},
	})
	conntest.Conformance(t, conntest.Pair{
		// close_notify is the half close, and a Close wakes a Read of the
		// TLS layer because it goes to the socket underneath.
		Name: "own with Layer(tls)", HalfClose: true, WakesBlocking: true, Interrupt: interrupt,
		New: func(t testing.TB) (net.Conn, net.Conn) {
			a, b := conntest.SocketPair(t)
			serverCfg, clientCfg := tlsConfigs(t)
			far := tls.Server(b, serverCfg)
			served := make(chan error, 1)
			go func() { served <- far.Handshake() }()
			c := Wrap(a)
			var tc *tls.Conn
			if err := c.Layer(func(under net.Conn) net.Conn { tc = tls.Client(under, clientCfg); return tc }); err != nil {
				t.Fatal(err)
			}
			if err := c.Step(t.Context(), testwait.Timeout(), tc.Handshake); err != nil {
				t.Fatal(err)
			}
			if err, _ := testwait.Recv(t, served, "the server's handshake"); err != nil {
				t.Fatal(err)
			}
			return c, far
		},
	})
}
