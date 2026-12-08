package svc

import (
	"encoding/json"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// revokeMember ends n2's membership, as the founder n1 publishes it.
func revokeMember(t *testing.T, n1, n2 *tnode, name string) {
	t.Helper()
	body, _ := json.Marshal(object.EndorsementBody{Subject: n2.Self(), Claim: "member", Name: name})
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindEndorsement,
		Metadata: object.Metadata{Scope: n1.Self(), Name: object.EndorsementName(n2.Self(), "member")}, Body: body}
	if _, err := n1.Engine().Publish(o, true); err != nil {
		t.Fatal(err)
	}
}

func (r *Registry) peerCounts(in, out string) (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.peerIn[in], r.peerOut[out]
}

// A member whose membership ends loses its streams: on the node that revokes,
// the pipe ends and the per-member slot goes back to zero, whatever the two
// ends were doing (a blocking service end, a half close with a silent client).
func TestRevokedMemberEndsItsStreamsAndGivesBackItsSlots(t *testing.T) {
	cases := []struct {
		name string
		// founderServes puts the service on the node that revokes (its guard is
		// the inbound one); else the client's node revokes (the outbound one).
		founderServes bool
		// serve is the service on n2: it gets the accepted socket and the
		// conn that reads what the stream carries.
		serve func(t *testing.T, started chan<- struct{}) func(in inbound, raw, c net.Conn)
	}{
		{"the service end is blocking", true, func(t *testing.T, started chan<- struct{}) func(inbound, net.Conn, net.Conn) {
			return func(_ inbound, raw, c net.Conn) {
				conntest.MakeBlocking(t, raw.(syscall.Conn))
				started <- struct{}{}
				_, _ = io.Copy(io.Discard, c) // until the stream ends
				_ = c.Close()
			}
		}},
		{"the service half-closes and the client is silent", false, func(t *testing.T, started chan<- struct{}) func(inbound, net.Conn, net.Conn) {
			return func(_ inbound, _, c net.Conn) {
				_ = closeWrite(c) // says goodbye, keeps listening
				started <- struct{}{}
				_, _ = io.Copy(io.Discard, c)
				_ = c.Close()
			}
		}},
		{"the revoking node's service half-closes", true, func(t *testing.T, started chan<- struct{}) func(inbound, net.Conn, net.Conn) {
			return func(_ inbound, _, c net.Conn) {
				_ = closeWrite(c)
				started <- struct{}{}
				_, _ = io.Copy(io.Discard, c)
				_ = c.Close()
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// client opens a stream to the service b on server; founder revokes the other.
			var client, server, founder, other *tnode
			var otherName string
			if tc.founderServes {
				founder, other = pair(t, "server", "laptop")
				server, client, otherName = founder, other, "laptop"
			} else {
				founder, other = pair(t, "laptop", "server")
				client, server, otherName = founder, other, "server"
			}
			if err := client.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
				t.Fatal(err)
			}
			if err := server.reg.Add(Spec{ID: "b", Allow: rules("a@*")}); err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{}, 1)
			serveInRaw(t, server, "b", tc.serve(t, started))
			present(t, server, "b")
			waitDir(t, client, "b@server", true)
			before := testfd.Snapshot(t)

			c, err := openStream(client.sock("a"), "b@server", "")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			testwait.Recv(t, started, "the service to take the stream")
			counts := func() (in, out int) {
				in, _ = server.reg.peerCounts(client.Self(), "")
				_, out = client.reg.peerCounts("", server.Self())
				return in, out
			}
			testwait.For(t, "both nodes to count the stream", func() bool { in, out := counts(); return in == 1 && out == 1 })

			revokeMember(t, founder, other, otherName)

			// The local client says nothing and does not close: only the revocation
			// can end the stream, and it must end the client's side of it too.
			_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the stream
			if _, err := io.ReadAll(c); err != nil {
				t.Fatalf("the client's stream did not end: %v", err)
			}
			// The revoking node's slot goes back to zero. The far node is not
			// asserted: a TCP link plugin hands the socket over in both
			// directions, so an interrupt aborts it with a reset (see the own
			// tests), but a copy-mode channel (ssh, tailscale, a plugin
			// without handover) runs through the plugin's unix socket, which
			// can only say "ended", and the far end then reads the plugin's
			// close as a goodbye. The test rig has only the second kind, so a
			// half closed stream that the service node revokes (the last case)
			// is covered for the far node by the own tests: an interrupt resets
			// a half closed socket whose send queue is empty.
			testwait.For(t, "the revoking node's slot to go back to zero", func() bool {
				in, out := counts()
				if tc.founderServes {
					return in == 0
				}
				return out == 0
			})
			c.Close()
			if !tc.founderServes { // the blocking case holds its dup of the service's socket until the test ends
				// The service closes its end when its read returns, which is after the
				// client's stream ended, so the descriptors settle a moment later.
				testwait.For(t, "the service to release its descriptors", func() bool { return len(testfd.Snapshot(t).Added(before)) == 0 })
				testfd.NoneAdded(t, before)
			}
		})
	}
}

// The service's own inbound cap refuses a stream while the caller still has
// room: two callers share it, and neither is at its outbound cap.
func TestServiceInboundSlotsAreHeldByOpenStreams(t *testing.T) {
	n := single(t, "laptop")
	for _, id := range []string{"a", "c"} {
		if err := n.reg.Add(Spec{ID: id, Reach: rules("*@*")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop", "c@laptop")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n, "b", func(in inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) })
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	var open []net.Conn
	defer func() {
		for _, c := range open {
			c.Close()
		}
	}()
	for i := 0; i < MaxStreamsPerLocal; i++ {
		id := "a"
		if i%2 == 1 {
			id = "c"
		}
		c, err := openStream(n.sock(id), "b@laptop", "")
		if err != nil {
			t.Fatalf("stream %d from %s: %v", i, id, err)
		}
		open = append(open, c)
	}
	_, err := openStream(n.sock("a"), "b@laptop", "")
	ue, ok := err.(*upgrade.Error)
	if !ok || ue.Status != 429 || !strings.Contains(ue.Detail, "to b") {
		t.Fatalf("got %v, want 429 busy from b's inbound slots", err)
	}
	open[0].Close()
	testwait.For(t, "an inbound slot to come back", func() bool {
		c, err := openStream(n.sock("a"), "b@laptop", "")
		if err == nil {
			open = append(open, c)
		}
		return err == nil
	})
}
