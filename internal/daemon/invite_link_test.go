//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// addLink installs a second link plugin on n whose self address is address.
func addLink(t *testing.T, n *enode, id, address string) {
	t.Helper()
	apply(t, n.d, man(object.KindExternalProgram, id, map[string]any{}), man(object.KindLink, id, map[string]any{"program": id}))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := &link.Client{Socket: filepath.Join(n.rt, "programs", id, "link.sock"), Self: link.Self{Name: n.name, Address: address}, Net: nil}
	c.Update(link.Self{Name: n.name, Address: address}, nil)
	go c.Run(ctx)
	testwait.For(t, id+" link", func() bool { l := n.d.Node().Links()[id]; _, up := l.Up(); return up })
}

func postInvite(n *enode) (int, string) {
	rec := request(n.d.controlMux(), "POST", "/v1/control/invites", `{}`)
	return rec.Code, rec.Body.String()
}

// An invitation without --link goes through the one link that is up and has
// an address, and otherwise names the links to choose from.
func TestInviteWithoutLinkPicksTheOnlyAddressedLink(t *testing.T) {
	a := meshOf(t, "a")[0]
	if code, body := postInvite(a); code != 201 {
		t.Fatalf("one addressed link: %d %s", code, body)
	}

	addLink(t, a, "quiet", "")
	if code, body := postInvite(a); code != 201 {
		t.Fatalf("a link without an address must be skipped: %d %s", code, body)
	}

	addLink(t, a, "second", "127.0.0.1:1")
	code, body := postInvite(a)
	if code != 409 || !strings.Contains(body, "second, tcp") || !strings.Contains(body, "link field") || strings.Contains(body, "quiet") {
		t.Fatalf("two addressed links: %d %s", code, body)
	}

	if _, err := a.d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindLink, Name: "tcp"}, {Kind: object.KindLink, Name: "second"}}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "addressed links gone", func() bool {
		code, _ := postInvite(a)
		return code == 409
	})
	code, body = postInvite(a)
	if code != 409 || !strings.Contains(body, "up: quiet") {
		t.Fatalf("no addressed link: %d %s", code, body)
	}
}
