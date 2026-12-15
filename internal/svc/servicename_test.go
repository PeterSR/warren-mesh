package svc

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestStreamAndQueryPinnedClaims(t *testing.T) {
	a, b := pair(t, "laptop", "server")
	ctx := context.Background()
	notes := publish(t, b, object.KindServiceName, "notes", struct{}{})
	uid := notes.Object.Metadata.UID
	other := publish(t, a, object.KindServiceName, "notes", struct{}{})
	if other.Object.Metadata.UID == uid {
		t.Fatal("two founders got the same uid")
	}
	if _, err := b.Engine().EndorseServiceClaim(a.Self(), "ServiceName:"+uid, false); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Engine().EndorseServiceClaim(a.Self(), "label:site=home", false); err != nil {
		t.Fatal(err)
	}
	if err := b.Store().SetPeerLabels(a.Self(), "reviewed=yes"); err != nil {
		t.Fatal(err)
	}
	publish(t, b, object.KindNodePolicy, "node", map[string]any{
		"accept": []any{map[string]any{"name": "attesters", "kinds": []string{"Program"}, "from": map[string]any{"keys": []string{a.Self()}}}},
		"inbound": selector.PeerRules{{Address: "caller@laptop", Node: &selector.NodeSelector{
			Labels: "reviewed=yes", Endorsed: "label:site=home", By: "rule:attesters",
		}}},
	})
	verified := true
	allow := selector.PeerRules{{Labels: "app=call", Name: "call*", Protocol: "echo/1",
		Verified: &verified, ServiceName: uid, Node: &selector.NodeSelector{Keys: []string{a.Self()}}}}
	if err := a.reg.Add(Spec{ID: "caller", Labels: map[string]string{"app": "call"}, Reach: rules("echo@server"), ServiceName: uid}); err != nil {
		t.Fatal(err)
	}
	if err := b.reg.Add(Spec{ID: "echo", Allow: allow, Protocols: []string{"echo/1"}, ServiceName: uid}); err != nil {
		t.Fatal(err)
	}
	seen := make(chan inbound, 4)
	serveIn(t, b, "echo", echoAll(seen))
	present(t, b, "echo")
	waitDir(t, a, "echo@server", true)
	waitDir(t, b, "caller@laptop", false)
	testwait.For(t, "claim and named endorser", func() bool {
		ok, _ := b.Engine().MatchesNode(selector.NodeSelector{Endorsed: "label:site=home", By: "rule:attesters"}, a.Self())
		return ok
	})
	c, err := openStream(a.sock("caller"), "echo@server", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "verified"); got != "echo:verified" {
		t.Fatal(got)
	}
	if in := <-seen; in.Key != a.Self() || in.Verified != "notes#"+uid {
		t.Fatalf("caller facts: %+v", in)
	}
	query := func(uid string) []Entry {
		var out struct{ Services []Entry }
		rule := selector.PeerRule{Address: "echo@*", Protocol: "echo/1", ServiceName: uid,
			Verified: &verified, Node: &selector.NodeSelector{Keys: []string{b.Self()}}}
		httpGetJSON(t, a.sock("caller"), "/v1/service/query?"+rule.Query().Encode(), &out)
		return out.Services
	}
	testwait.For(t, "verified query match", func() bool { return len(query(uid)) == 1 })
	if len(query(other.Object.Metadata.UID)) != 0 {
		t.Fatal("another founder's same-name ServiceName verified")
	}
	wire := http.Header{}
	wire.Set(HeaderTo, "echo@server")
	wire.Set(HeaderFrom, "caller@laptop")
	wire.Set(HeaderCallerKey, b.Self())
	wire.Set(HeaderVerified, "forged#"+uid)
	c, err = a.OpenStream(ctx, b.Self(), wire)
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, c, "ignored headers")
	if in := <-seen; in.Key != a.Self() || in.Verified != "notes#"+uid {
		t.Fatalf("peer supplied the caller facts: %+v", in)
	}
	refused := func(from string) {
		t.Helper()
		wire.Set(HeaderFrom, from)
		c, err := a.OpenStream(ctx, b.Self(), wire)
		if c != nil {
			c.Close()
		}
		wantErr(t, err, 403, "refused")
	}
	refused("admin@laptop")
	refused("caller@server")
	refused("-@box.laptop")
	held, err := openStream(a.sock("caller"), "echo@server", "")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	_ = held.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
	if _, err := b.Engine().EndorseServiceClaim(a.Self(), "ServiceName:"+uid, true); err != nil {
		t.Fatal(err)
	}
	if _, err := held.Read(make([]byte, 1)); err == nil {
		t.Fatal("verified stream was still open after revocation")
	} else if err, ok := err.(net.Error); ok && err.Timeout() {
		t.Fatal("verified stream did not close on revocation")
	}
	wire.Set(HeaderFrom, "caller@laptop")
	rc, err := a.OpenStream(ctx, b.Self(), wire)
	if rc != nil {
		rc.Close()
	}
	wantErr(t, err, 403, "unendorsed")
	testwait.For(t, "revoked query match removed", func() bool { return len(query(uid)) == 0 })
}

// A caller that fails only on a claim that can still arrive is told
// unendorsed; a caller that fails on the address stays refused; and the same
// open succeeds once the endorsement lands.
func TestStreamUnendorsedThenEndorsed(t *testing.T) {
	a, b := pair(t, "laptop", "server")
	ctx := context.Background()
	notes := publish(t, b, object.KindServiceName, "notes", struct{}{})
	uid := notes.Object.Metadata.UID
	allow := selector.PeerRules{{Address: "caller@laptop", ServiceName: uid}}
	if err := b.reg.Add(Spec{ID: "echo", Allow: allow}); err != nil {
		t.Fatal(err)
	}
	if err := a.reg.Add(Spec{ID: "caller", Reach: rules("echo@server")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, b, "echo", echoAll(make(chan inbound, 4)))
	present(t, b, "echo")
	waitDir(t, a, "echo@server", true)
	open := func(from string) error {
		wire := http.Header{}
		wire.Set(HeaderTo, "echo@server")
		wire.Set(HeaderFrom, from)
		c, err := a.OpenStream(ctx, b.Self(), wire)
		if c != nil {
			c.Close()
		}
		return err
	}
	wantErr(t, open("caller@laptop"), 403, "unendorsed")
	wantErr(t, open("other@laptop"), 403, "refused")
	// The code survives the hop through the caller's own node.
	if c, err := openStream(a.sock("caller"), "echo@server", ""); err == nil {
		c.Close()
		t.Fatal("opened without the endorsement")
	} else {
		wantErr(t, err, 403, "unendorsed")
	}
	if _, err := b.Engine().EndorseServiceClaim(a.Self(), "ServiceName:"+uid, false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "endorsement lets the caller in", func() bool { return open("caller@laptop") == nil })
}

// The caller-side reach check answers like the allow check: unendorsed when
// the target fails it only on a claim that can still arrive, refused when a
// non-claim part fails.
func TestReachUnendorsedThenEndorsed(t *testing.T) {
	a, b := pair(t, "laptop", "server")
	notes := publish(t, a, object.KindServiceName, "notes", struct{}{})
	uid := notes.Object.Metadata.UID
	if err := b.reg.Add(Spec{ID: "echo", Allow: rules("caller@laptop")}); err != nil {
		t.Fatal(err)
	}
	if err := a.reg.Add(Spec{ID: "caller", Reach: selector.PeerRules{{Address: "echo@*", ServiceName: uid}}}); err != nil {
		t.Fatal(err)
	}
	if err := a.reg.Add(Spec{ID: "narrow", Reach: selector.PeerRules{{Address: "other@*", ServiceName: uid}}}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, b, "echo", echoAll(make(chan inbound, 4)))
	present(t, b, "echo")
	waitDir(t, a, "echo@server", true)
	if c, err := openStream(a.sock("narrow"), "echo@server", ""); err == nil {
		c.Close()
		t.Fatal("opened outside reach")
	} else {
		wantErr(t, err, 403, "refused")
	}
	if c, err := openStream(a.sock("caller"), "echo@server", ""); err == nil {
		c.Close()
		t.Fatal("opened before the target held the claim")
	} else {
		wantErr(t, err, 403, "unendorsed")
	}
	if _, err := a.Engine().EndorseServiceClaim(b.Self(), "ServiceName:"+uid, false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "endorsement puts the target in reach", func() bool {
		c, err := openStream(a.sock("caller"), "echo@server", "")
		if err == nil {
			c.Close()
		}
		return err == nil
	})
}

// A node-wide inbound policy that fails on a claim stays refused: only the
// service's own allow rules can answer unendorsed.
func TestInboundPolicyClaimStaysRefused(t *testing.T) {
	a, b := pair(t, "laptop", "server")
	ctx := context.Background()
	notes := publish(t, b, object.KindServiceName, "notes", struct{}{})
	uid := notes.Object.Metadata.UID
	publish(t, b, object.KindNodePolicy, "node", map[string]any{
		"accept":  []any{},
		"inbound": selector.PeerRules{{Address: "caller@laptop", ServiceName: uid}},
	})
	if err := b.reg.Add(Spec{ID: "echo", Allow: rules("caller@laptop")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, b, "echo", echoAll(make(chan inbound, 4)))
	present(t, b, "echo")
	wire := http.Header{}
	wire.Set(HeaderTo, "echo@server")
	wire.Set(HeaderFrom, "caller@laptop")
	c, err := a.OpenStream(ctx, b.Self(), wire)
	if c != nil {
		c.Close()
	}
	wantErr(t, err, 403, "refused")
}
