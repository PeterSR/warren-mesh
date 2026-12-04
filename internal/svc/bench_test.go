package svc

import (
	"io"
	"net"
	"testing"
)

// benchPair is a cross-node setup: a on the first node opens streams to b on
// the second, which discards (or counts) what it reads and answers "ok".
func benchPair(b *testing.B) (*tnode, func(proto string) net.Conn) {
	b.Helper()
	n1, n2 := pair(b, "laptop", "server")
	if err := n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
		b.Fatal(err)
	}
	if err := n2.reg.Add(Spec{ID: "b", Allow: rules("a@*")}); err != nil {
		b.Fatal(err)
	}
	serveIn(b, n2, "b", func(in inbound, c net.Conn) {
		defer c.Close()
		_, _ = io.Copy(io.Discard, c)
		_, _ = c.Write([]byte("ok"))
	})
	present(b, n2, "b")
	waitDir(b, n1, "b@server", true)
	return n1, func(string) net.Conn {
		c, err := openStream(n1.sock("a"), "b@server", "")
		if err != nil {
			b.Fatal(err)
		}
		return c
	}
}

// BenchmarkStreamThroughput100MiB sends 100 MiB through one cross-node stream.
func BenchmarkStreamThroughput100MiB(b *testing.B) {
	_, open := benchPair(b)
	const size = 100 << 20
	chunk := make([]byte, 64<<10)
	b.SetBytes(size)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := open("")
		for sent := 0; sent < size; sent += len(chunk) {
			if _, err := c.Write(chunk); err != nil {
				b.Fatal(err)
			}
		}
		_ = closeWrite(c)
		if _, err := io.ReadAll(c); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

// BenchmarkStreamOpenLatency measures opening a cross-node stream and
// getting the first byte back, after the first one has set things up.
func BenchmarkStreamOpenLatency(b *testing.B) {
	_, open := benchPair(b)
	c := open("")
	_ = closeWrite(c)
	_, _ = io.ReadAll(c)
	c.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := open("")
		_ = closeWrite(c)
		if _, err := io.ReadAll(c); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

// BenchmarkStreamOpenLatencyLocal is the same with both services on one node.
func BenchmarkStreamOpenLatencyLocal(b *testing.B) {
	n := single(b, "laptop")
	n.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop"), Reach: rules("*@*")})
	serveIn(b, n, "b", func(in inbound, c net.Conn) {
		defer c.Close()
		_, _ = io.Copy(io.Discard, c)
		_, _ = c.Write([]byte("ok"))
	})
	present(b, n, "b")
	waitDir(b, n, "b@laptop", true)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, err := openStream(n.sock("a"), "b@laptop", "")
		if err != nil {
			b.Fatal(err)
		}
		_ = closeWrite(c)
		_, _ = io.ReadAll(c)
		c.Close()
	}
}
