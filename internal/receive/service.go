package receive

import (
	"fmt"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// MatchServicePeer evaluates the supplied rules and, on remote opens, the
// committed inbound policy against the same active-member and claim view.
// pinned is the ServiceName uid of the local service issuing the query or
// receiving the stream. The returned name includes the full verified uid.
func (e *Engine) MatchServicePeer(key string, peer selector.Peer, pinned string, rules selector.PeerRules, inbound bool) (bool, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil || (e.mesh != "" && (e.departure != "" || !e.view.Active(e.Self()) || !e.view.Active(key))) ||
		(e.mesh == "" && (inbound || key != e.Self())) {
		return false, ""
	}
	p, err := e.policy()
	if err != nil || (inbound && !p.listen) {
		return false, ""
	}
	all := rules
	if inbound && p.inbound != nil {
		all = slices.Concat(rules, p.inbound)
	}
	var labels, platform bool
	var uids []string
	for _, rule := range all {
		if rule.Node != nil {
			labels = labels || rule.Node.Labels != ""
			platform = platform || rule.Node.Platform != ""
		}
		if rule.ServiceName != "" && !slices.Contains(uids, rule.ServiceName) {
			uids = append(uids, rule.ServiceName)
		}
	}
	f, err := e.peerNodeFacts(p, key, labels, platform)
	if err != nil {
		return false, ""
	}
	if peer.Child != "" && f.Name() == "" {
		return false, ""
	}
	peer.Node = f
	verified := ""
	if peer.Child == "" && e.mesh != "" {
		if pinned != "" {
			local, err := e.serviceNameHeld(e.Self(), pinned)
			if err != nil {
				return false, ""
			}
			if local != "" {
				remote, err := e.serviceNameHeld(key, pinned)
				if err != nil {
					return false, ""
				}
				if remote != "" {
					verified = remote + "#" + pinned
				}
			}
		}
		for _, uid := range uids {
			name, err := e.serviceNameHeld(key, uid)
			if err != nil {
				return false, ""
			}
			if name != "" {
				peer.ServiceNameUIDs = append(peer.ServiceNameUIDs, uid)
			}
		}
	}
	peer.Verified = verified != ""
	if inbound && p.inbound != nil && !matchesServiceRules(p.inbound, peer) {
		return false, ""
	}
	ok := rules == nil || matchesServiceRules(rules, peer)
	return ok && *f.err == nil, verified
}

// ServiceFactsChanged wakes directory consumers after local peer labels change.
func (e *Engine) ServiceFactsChanged() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.signal()
}

func matchesServiceRules(rules selector.PeerRules, peer selector.Peer) bool {
	for _, rule := range rules {
		if (rule.Labels == "" || peer.Labels != nil) && rule.Matches(peer) {
			return true
		}
	}
	return false
}

// EndorseServiceClaim publishes or revokes a ServiceName or label claim at
// the local operator's request. Claiming a ServiceName cannot create a new
// root, since the signing node must already hold the claim.
func (e *Engine) EndorseServiceClaim(subject, claim string, revoke bool) (*object.Version, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, err
	}
	if object.CanonicalKey(subject) != nil || (!revoke && !e.view.Active(subject)) {
		return nil, fmt.Errorf("%w: subject must be an active member", object.ErrInvalid)
	}
	o := endorsement(e.Self(), object.EndorsementBody{Subject: subject, Claim: claim})
	switch {
	case strings.HasPrefix(claim, "ServiceName:"):
		uid := strings.TrimPrefix(claim, "ServiceName:")
		if !object.IsBase32ID(uid) {
			return nil, fmt.Errorf("%w: expected a full ServiceName uid", object.ErrInvalid)
		}
		if !revoke {
			owner, err := e.serviceNameClaim(e.Self(), uid)
			if err != nil {
				return nil, err
			}
			if owner.UID == "" {
				return nil, fmt.Errorf("%w: this node does not hold that ServiceName", object.ErrInvalid)
			}
			o.Metadata.Owners = []object.Owner{owner}
		}
	case strings.HasPrefix(claim, "label:"):
		if !object.ValidClaim(claim) {
			return nil, fmt.Errorf("%w: expected a label:key=value claim", object.ErrInvalid)
		}
	default:
		return nil, fmt.Errorf("%w: expected a ServiceName or label claim", object.ErrInvalid)
	}
	v, err := e.publish(o, revoke)
	if err == nil {
		err = e.afterReceive()
	}
	return v, err
}
