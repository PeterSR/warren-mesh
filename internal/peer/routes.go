package peer

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

const routesPath = "/v1/peer/routes"

// MaxSharedRoutes bounds the routes one answer carries: a node keeps at
// most 256 routes back to the nodes it admitted.
const MaxSharedRoutes = 256

// routesBytes bounds an answer: MaxSharedRoutes entries of a link name, an
// address of at most linkapi.MaxAddressLen, a key and a node name.
const routesBytes = 512 << 10

// SharedRoute is a route one member gives another: the address that node
// Key (named Name) gave for itself on link Link when it joined through the
// member that shares it. A receiver takes it only from the member that
// admitted Key, and a route counts only once the node at the address
// proves Key.
type SharedRoute struct {
	Link    string `json:"link"`
	Address string `json:"address"`
	Key     string `json:"key"`
	Name    string `json:"name"`
}

type routesAnswer struct {
	Routes []SharedRoute `json:"routes"`
}

func (s *Session) serveRoutes(w http.ResponseWriter) {
	n := s.node
	n.mu.Lock()
	closed := s.closed || (s.id.inbound && !n.listen)
	n.mu.Unlock()
	if _, _, active, _ := n.engine.Channel(s.id.key); !active || closed {
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
		return
	}
	answer := routesAnswer{Routes: []SharedRoute{}}
	if n.routes != nil {
		answer.Routes = append(answer.Routes, n.routes(s.id.key)...)
	}
	if len(answer.Routes) > MaxSharedRoutes {
		answer.Routes = answer.Routes[:MaxSharedRoutes]
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(handshakeTimeout))
	upgrade.WriteJSON(w, http.StatusOK, answer)
}

// ErrNoRoutes is the answer of a member that does not share routes (an
// older Warren).
var ErrNoRoutes = errors.New("peer: the member does not share routes")

// SharedRoutes asks member key for the routes it shares with this node,
// over the session's pipe in either direction.
func (n *Node) SharedRoutes(ctx context.Context, key string) ([]SharedRoute, error) {
	client, err := n.pairedClient(ctx, key)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://warren"+routesPath, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNoRoutes
	}
	if resp.StatusCode != http.StatusOK {
		return nil, upgrade.ReadError(resp)
	}
	var answer routesAnswer
	if err := readJSON(resp.Body, routesBytes, &answer); err != nil {
		return nil, err
	}
	if len(answer.Routes) > MaxSharedRoutes {
		return nil, errors.New("peer: too many shared routes")
	}
	return answer.Routes, nil
}
