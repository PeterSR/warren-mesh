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
	ok, verified, _ := e.CheckServicePeer(key, peer, pinned, rules, inbound)
	return ok, verified
}

// CheckServicePeer is MatchServicePeer that also reports, for a refusal,
// whether the peer fails only on claims or endorsements that can still
// arrive (see claimPending).
func (e *Engine) CheckServicePeer(key string, peer selector.Peer, pinned string, rules selector.PeerRules, inbound bool) (ok bool, verified string, pending bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil || (e.mesh != "" && (e.departure != "" || !e.view.Active(e.Self()) || !e.view.Active(key))) ||
		(e.mesh == "" && (inbound || key != e.Self())) {
		return false, "", false
	}
	p, err := e.policy()
	if err != nil || (inbound && !p.listen) {
		return false, "", false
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
		return false, "", false
	}
	if peer.Child != "" && f.Name() == "" {
		return false, "", false
	}
	peer.Node = f
	if peer.Child == "" && e.mesh != "" {
		if pinned != "" {
			local, err := e.serviceNameHeld(e.Self(), pinned)
			if err != nil {
				return false, "", false
			}
			if local != "" {
				remote, err := e.serviceNameHeld(key, pinned)
				if err != nil {
					return false, "", false
				}
				if remote != "" {
					verified = remote + "#" + pinned
				}
			}
		}
		for _, uid := range uids {
			name, err := e.serviceNameHeld(key, uid)
			if err != nil {
				return false, "", false
			}
			if name != "" {
				peer.ServiceNameUIDs = append(peer.ServiceNameUIDs, uid)
			}
		}
	}
	peer.Verified = verified != ""
	if inbound && p.inbound != nil && !matchesServiceRules(p.inbound, peer) {
		return false, "", false
	}
	ok = rules == nil || matchesServiceRules(rules, peer)
	ok = ok && *f.err == nil
	return ok, verified, !ok && *f.err == nil && e.mesh != "" && claimPending(rules, peer, pinned != "")
}

// ServiceFactsChanged wakes directory consumers after local peer labels change.
func (e *Engine) ServiceFactsChanged() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.signal()
}

// claimPending reports whether some rule fails the peer only on parts that
// an endorsement can still change (serviceName, verified, node endorsed and
// by for label: and ServiceName: claims; member, name and unknown patterns
// never change that way) and would match with them set aside. A part the peer's node controls
// or that never changes by endorsement (address, name, node keys) keeps the
// refusal final. verified waits on a claim only when the service is pinned
// to a ServiceName and the rule wants true; otherwise it is a plain part. A
// child caller never matches those parts at all.
func claimPending(rules selector.PeerRules, peer selector.Peer, pinned bool) bool {
	if peer.Child != "" {
		return false
	}
	for _, rule := range rules {
		relaxed := rule
		relaxed.ServiceName = ""
		waitsVerified := pinned && rule.Verified != nil && *rule.Verified
		if waitsVerified {
			relaxed.Verified = nil
		}
		waitsEndorsed := rule.Node != nil && (strings.HasPrefix(rule.Node.Endorsed, "label:") || strings.HasPrefix(rule.Node.Endorsed, "ServiceName:"))
		if n := rule.Node; n != nil {
			c := *n
			if waitsEndorsed {
				c.Endorsed, c.By = "", ""
			}
			relaxed.Node = &c
			if c.Labels == "" && len(c.Names) == 0 && len(c.Keys) == 0 && c.Platform == "" && c.Endorsed == "" && !c.IsEverything() {
				relaxed.Node = nil
			}
		}
		if rule.ServiceName == "" && !waitsVerified && !waitsEndorsed {
			continue
		}
		bare := relaxed.Address == "" && relaxed.Name == "" && relaxed.Labels == "" && relaxed.Protocol == "" &&
			relaxed.Verified == nil && relaxed.Node == nil && !relaxed.Operator
		if (bare || matchesServiceRules(selector.PeerRules{relaxed}, peer)) && rule.Validate() == nil {
			return true
		}
	}
	return false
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
