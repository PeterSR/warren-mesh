package peer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestFailedPeerProofKeepsNoPrefix(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", false, store.Options{})
	d := h.node("delta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(b)
	d.join(c)
	_, chain, err := d.e.Proof(d.fp())
	must(t, err)
	old, err := object.ParseVersion(chain[0])
	must(t, err)
	prefix := signed(t, a, old.Object, old.Seq+40, old.HLC, false)
	b.publish(memberFact(b.fp(), c.fp(), c.name), true)
	chain[0] = prefix.Envelope
	mesh := b.e.State().Mesh
	t.Run("listener", func(t *testing.T) {
		raw, err := dial(d.ctx, h, b.name, b.fp(), d.key)
		must(t, err)
		defer raw.Close()
		_, err = request(raw, openPath, openRequest{Purpose: "peer", Mesh: mesh, Chain: wrapEnvelopes(chain)}, true)
		if !upgrade.IsCode(err, "not-member") || b.has(prefix) {
			t.Fatalf("failed proof changed its valid prefix: %v", err)
		}
	})
	t.Run("dialler", func(t *testing.T) {
		payload, err := json.Marshal(wrapEnvelopes(chain))
		must(t, err)
		reply := make(chan error, 1)
		link := linkFunc(func(ctx context.Context, _ string) (*own.Conn, error) {
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				c, _, err := authenticate(ctx, server, d.key, true)
				if err != nil {
					reply <- err
					return
				}
				req, err := http.ReadRequest(bufio.NewReader(c))
				if err == nil {
					_, err = io.Copy(io.Discard, req.Body)
				}
				if err != nil {
					reply <- err
					return
				}
				reply <- writeResponse(c, http.StatusSwitchingProtocols, http.Header{
					"X-Warren-Mesh":    {mesh},
					"X-Warren-Chain":   {base64.StdEncoding.EncodeToString(payload)},
					"X-Warren-Reverse": {strings.Repeat("x", minNonce)},
				}, nil)
			}()
			return own.Wrap(client), nil
		})
		_, err = b.n.Connect(b.ctx, link, d.name, d.fp())
		must(t, <-reply)
		if !errors.Is(err, receive.ErrNotMember) || b.has(prefix) {
			t.Fatalf("failed response proof changed its valid prefix: %v", err)
		}
	})
}

type linkFunc func(context.Context, string) (*own.Conn, error)

func (f linkFunc) Dial(ctx context.Context, address string) (*own.Conn, error) {
	return f(ctx, address)
}

func TestJoinRetriesAfterLostAnswer(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	_ = b.connect(a)
	mesh := a.e.State().Mesh
	cn, err := dial(c.ctx, h, a.name, a.fp(), c.key)
	must(t, err)
	data, err := json.Marshal(openRequest{Purpose: "join", Mesh: mesh, Node: c.name, Secret: "admission-test"})
	must(t, err)
	req, err := http.NewRequest(http.MethodPost, "http://warren"+openPath, bytes.NewReader(data))
	must(t, err)
	must(t, req.Write(cn))
	testwait.For(t, "both sponsors see the admitted key", func() bool { return a.e.State().Members.Active(c.fp()) && b.e.State().Members.Active(c.fp()) })
	_ = cn.Close()
	if b.e.State().Members.Name(c.fp()) != "" {
		t.Fatal("joiner unexpectedly published a self-name")
	}
	// The alternate sponsor can return the live admission even when it
	// cannot create a new admission under its own name.
	o := memberFact(b.fp(), c.fp(), "different")
	mismatched := b.publish(o, false)
	b.clock.wall.Add(int64(-3 * time.Minute))
	c.join(b)
	if c.e.State().Members.Name(c.fp()) != c.name {
		t.Fatal("the retry lost the admitted name")
	}
	if !b.has(mismatched) || c.has(mismatched) {
		t.Fatal("retry replaced or returned the alternate sponsor's mismatched grant")
	}
}

func TestUnclaimedAdmissionReservesName(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	_ = b.connect(a)
	guest := key(t).Fingerprint()
	_, err := a.e.Sponsor(guest, "guest", "invite")
	must(t, err)
	testwait.For(t, "alternate sponsor sees admission without self-name", func() bool {
		v := b.e.State().Members
		return v.Active(guest) && v.Name(guest) == ""
	})
	if _, err := b.e.Sponsor(key(t).Fingerprint(), "guest", "invite"); !errors.Is(err, receive.ErrNameTaken) {
		t.Fatalf("another sponsor reused the reserved name: %v", err)
	}
	a.publish(memberFact(a.fp(), guest, "guest"), true)
	testwait.For(t, "reservation revoked", func() bool { return !b.e.State().Members.Active(guest) })
	_, err = b.e.Sponsor(key(t).Fingerprint(), "guest", "invite")
	must(t, err)
}

func TestValidPeerProofRecoversOwnAdmission(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	_, chain, err := b.e.Proof(b.fp())
	must(t, err)
	old, err := object.ParseVersion(chain[0])
	must(t, err)
	newer := signed(t, a, old.Object, old.Seq+3000, old.HLC, false)
	b.receive(newer, receive.Stored)
	_, err = a.db.Commit(&store.Mutation{Removals: []store.Removal{{Key: old.Key(), Signer: old.Signer}}})
	must(t, err)
	must(t, a.e.Sweep())
	_ = b.connect(a)
	if !a.has(newer) || !a.e.State().Members.Active(b.fp()) || a.e.State().StateRegressed != 1 {
		t.Fatal("valid proof did not restore an own admission after state loss")
	}
	next := a.publish(program(a.fp(), "after-recovery", "/test", 0), false)
	if next.Seq <= newer.Seq {
		t.Fatalf("recovered own admission did not raise the sequence: %d <= %d", next.Seq, newer.Seq)
	}
}

func TestBriefReadmissionSkipsFullScan(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, root.e.Genesis(root.name))
	b.join(root)
	prior := root.e.State().Resync
	root.publish(memberFact(root.fp(), b.fp(), b.name), true)
	if root.e.State().Members.Reachable(b.fp()) {
		t.Fatal("test never lost reachability")
	}
	_, err := root.e.Sponsor(b.fp(), b.name, "invite")
	must(t, err)
	if state := root.e.State(); !state.Members.Reachable(b.fp()) || state.Resync != prior {
		t.Fatal("brief loss of reachability requested a mesh-wide scan")
	}
}

func TestJoinWaitsForSlowAdmission(t *testing.T) {
	if testing.Short() {
		t.Skip("waits 15s")
	}
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	joiner := h.node("joiner", true, store.Options{})
	must(t, root.e.Genesis(root.name))
	root.n.admit = func(ctx context.Context, req JoinRequest) (string, error) {
		timer := time.NewTimer(15 * time.Second) // testwait:ok deliberate slow admission the test measures
		defer timer.Stop()
		select {
		case <-timer.C:
			return "invite", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	joiner.join(root)
}
