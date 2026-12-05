package upgrade

import (
	"bufio"
	"net"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
)

// A connection that was read through a bufio.Reader and is then wrapped
// hands out what the reader had buffered first, and is a connection in
// every other respect, half close included.
func TestWrapConforms(t *testing.T) {
	const prefix = "buffered by the reader"
	conntest.Conformance(t, conntest.Pair{
		Name:      "Wrap over unix",
		HalfClose: true,
		Prefix:    prefix,
		New: func(t testing.TB) (net.Conn, net.Conn) {
			mine, far := conntest.SocketPair(t)
			if _, err := far.Write([]byte(prefix)); err != nil {
				t.Fatal(err)
			}
			br := bufio.NewReader(mine)
			if _, err := br.Peek(len(prefix)); err != nil {
				t.Fatal(err)
			}
			w := Wrap(mine, br)
			if _, ok := w.(*bufConn); !ok {
				t.Fatalf("Wrap returned a %T, want its buffering wrapper", w)
			}
			return w, far
		},
	})
}
