package receive

import (
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

type factsFake struct{ name, key string }

func (f factsFake) Name() string              { return f.name }
func (f factsFake) Key() string               { return f.key }
func (f factsFake) Labels() map[string]string { return nil }
func (f factsFake) Platform() string          { return "linux/amd64" }
func (f factsFake) HasClaim(_, _ string) bool { return false }

func TestClaimPending(t *testing.T) {
	uid := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	yes, no := true, false
	peer := selector.Peer{Service: "x-backend", Node: factsFake{name: "laptop", key: "ed25519:k"}}
	for _, c := range []struct {
		name     string
		rule     selector.PeerRule
		want     bool
		unpinned bool
	}{
		{"serviceName alone", selector.PeerRule{ServiceName: uid}, true, false},
		{"address and serviceName", selector.PeerRule{Address: "x-backend@*", ServiceName: uid}, true, false},
		{"verified", selector.PeerRule{Name: "x-*", Verified: &yes}, true, false},
		{"node endorsed", selector.PeerRule{Name: "x-*", Node: &selector.NodeSelector{Endorsed: "label:a=b"}}, true, false},
		{"node endorsed by", selector.PeerRule{Node: &selector.NodeSelector{Endorsed: "label:a=b", By: "self", Names: []string{"lap*"}}}, true, false},
		{"verified true, service not pinned", selector.PeerRule{Name: "x-*", Verified: &yes}, false, true},
		{"verified false, pinned", selector.PeerRule{Name: "x-*", Verified: &no}, false, false},
		{"endorsed bogus", selector.PeerRule{Name: "x-*", Node: &selector.NodeSelector{Endorsed: "bogus"}}, false, false},
		{"endorsed name claim", selector.PeerRule{Name: "x-*", Node: &selector.NodeSelector{Endorsed: "name"}}, false, false},
		{"endorsed ServiceName claim", selector.PeerRule{Name: "x-*", Node: &selector.NodeSelector{Endorsed: "ServiceName:" + uid}}, true, false},
		{"endorsed label, wrong platform", selector.PeerRule{Node: &selector.NodeSelector{Endorsed: "label:a=b", Platform: "darwin/*"}}, false, false},
		{"wrong address", selector.PeerRule{Address: "other@*", ServiceName: uid}, false, false},
		{"wrong name", selector.PeerRule{Name: "y-*", ServiceName: uid}, false, false},
		{"wrong node name", selector.PeerRule{ServiceName: uid, Node: &selector.NodeSelector{Names: []string{"pi"}}}, false, false},
		{"wrong node key", selector.PeerRule{ServiceName: uid, Node: &selector.NodeSelector{Keys: []string{"ed25519:z"}}}, false, false},
		{"no claim part", selector.PeerRule{Name: "y-*"}, false, false},
		{"operator", selector.PeerRule{Operator: true}, false, false},
	} {
		if got := claimPending(selector.PeerRules{c.rule}, peer, !c.unpinned); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
	// One rule that is only waiting is enough.
	mixed := selector.PeerRules{{Name: "y-*"}, {ServiceName: uid}}
	if !claimPending(mixed, peer, true) {
		t.Error("mixed rules: want pending")
	}
	child := peer
	child.Child = "c"
	if claimPending(selector.PeerRules{{ServiceName: uid}}, child, true) {
		t.Error("a child caller never waits on a claim")
	}
}
