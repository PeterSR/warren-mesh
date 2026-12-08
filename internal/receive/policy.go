package receive

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

type accessRule struct {
	name  string
	kinds []string
	from  selector.NodeSelector
}

type policy struct {
	rules         []accessRule
	listen, relay bool
	inbound       selector.PeerRules
}

func (e *Engine) policy() (policy, error) {
	p := policy{listen: true, relay: true}
	id := object.Identity{Kind: object.KindNodePolicy, Scope: e.Self(), Name: object.FixedName}
	row, err := e.db.Committed(id.Key())
	if errors.Is(err, store.ErrNotFound) {
		return p, nil
	}
	if err != nil {
		return p, err
	}
	if e.policyDigest == row.Digest {
		return e.cachedPolicy, nil
	}
	v, err := e.db.Blob(row.Digest)
	if err != nil {
		return p, err
	}
	if !v.Deleted {
		var spec struct {
			Accept        []object.AcceptRule
			Inbound       selector.PeerRules
			Listen, Relay *bool
		}
		if err := json.Unmarshal(v.Object.Spec, &spec); err != nil {
			return p, err
		}
		if spec.Listen != nil {
			p.listen = *spec.Listen
		}
		if spec.Relay != nil {
			p.relay = *spec.Relay
		}
		if object.UnknownFields(&v.Object) != nil {
			spec.Accept = nil
			// An unknown policy field must not widen a stream grant.
			spec.Inbound = selector.PeerRules{{}}
		}
		p.inbound = spec.Inbound
		for _, rule := range spec.Accept {
			from, err := selector.ParseNodeSelectorJSON(rule.From, selector.Restricted|selector.InAccept)
			if err != nil {
				return p, err
			}
			if err := selector.CheckAcceptRule(rule.Name, rule.Kinds, from); err != nil {
				return p, err
			}
			p.rules = append(p.rules, accessRule{rule.Name, rule.Kinds, from})
		}
	}
	e.policyDigest, e.cachedPolicy = row.Digest, p
	return p, nil
}

// PeerSettings exposes the committed listen and relay switches to the host.
func (e *Engine) PeerSettings() (listen, relay bool, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return false, false, e.fault
	}
	p, err := e.policy()
	return p.listen, p.relay, err
}

// Accepted reports whether the committed policy grants an active member a
// kind, including the logs and status grants. It is an observation.
func (e *Engine) Accepted(key, kind string) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return false, e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) {
		return false, nil
	}
	p, err := e.policy()
	if err != nil {
		return false, e.failed(err)
	}
	return e.accepted(p, key, kind)
}

func (e *Engine) accepted(p policy, key, kind string) (bool, error) {
	if !(e.view.Active(key) || (key != "" && key == e.acceptLeaver && e.view.Reachable(key))) || !object.Grantable(kind) {
		return false, nil
	}
	for _, r := range p.rules {
		if !slices.Contains(r.kinds, object.GrantAll) && !slices.Contains(r.kinds, kind) {
			continue
		}
		ok, err := e.matchesAccess(p, r, key)
		if ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

func (e *Engine) matchesAccess(p policy, r accessRule, key string) (bool, error) {
	var claimErr error
	f := nodeFacts{engine: e, policy: p, key: key, err: &claimErr}
	if r.from.Platform != "" {
		platform, err := e.nodePlatform(key)
		if err != nil || platform == "" {
			return false, err
		}
		f.platform = platform
	}
	ok := r.from.Matches(f)
	return ok, claimErr
}

// MatchesNode resolves a node-scoped selector against the current member
// view, including named accept rules used as label endorsers.
func (e *Engine) MatchesNode(sel selector.NodeSelector, key string) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return false, e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) {
		return false, nil
	}
	if !e.view.Active(key) {
		return false, nil
	}
	p, err := e.policy()
	if err != nil {
		return false, e.failed(err)
	}
	f, err := e.peerNodeFacts(p, key, sel.Labels != "", sel.Platform != "")
	if err != nil {
		return false, err
	}
	ok := sel.Matches(f)
	return ok, *f.err
}

func (e *Engine) peerNodeFacts(p policy, key string, labels, platform bool) (nodeFacts, error) {
	f := nodeFacts{engine: e, policy: p, key: key, err: new(error)}
	if platform {
		var err error
		f.platform, err = e.nodePlatform(key)
		if err != nil {
			return f, err
		}
	}
	if labels {
		v, err := e.writtenVersion(object.Identity{Kind: object.KindNode, Scope: key, Name: object.FixedName}, key)
		if err != nil {
			return f, err
		}
		var spec struct{ Labels map[string]string }
		if v != nil && !v.Deleted && json.Unmarshal(v.Object.Spec, &spec) == nil {
			f.labels = spec.Labels
		}
		local, err := e.db.PeerLabel(key)
		if err != nil {
			return f, err
		}
		if local != "" && f.labels == nil {
			f.labels = map[string]string{}
		}
		for part := range strings.SplitSeq(local, ",") {
			if k, v, ok := strings.Cut(part, "="); ok {
				f.labels[k] = v
			}
		}
	}
	return f, nil
}

func (e *Engine) nodePlatform(key string) (string, error) {
	id := object.Identity{Kind: object.KindStatus, Scope: key, Name: "node.summary"}
	v, err := e.writtenVersion(id, key)
	if err != nil || v == nil || v.Deleted {
		return "", err
	}
	var summary struct{ Platform string }
	if json.Unmarshal(v.Object.Body, &summary) != nil {
		return "", nil
	}
	return summary.Platform, nil
}

func (e *Engine) writtenVersion(id object.Identity, signer string) (*object.Version, error) {
	row, err := e.db.Version(id.Key(), signer)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return e.db.Blob(row.Digest)
}

type nodeFacts struct {
	engine        *Engine
	policy        policy
	key, platform string
	labels        map[string]string
	// self is the key `by: self` names: this node in node-scoped objects
	// ("" stands for it), the scope key in mesh-scoped ones.
	self string
	err  *error
}

func (f nodeFacts) Name() string              { return f.engine.view.Name(f.key) }
func (f nodeFacts) Key() string               { return f.key }
func (f nodeFacts) Labels() map[string]string { return f.labels }
func (f nodeFacts) Platform() string          { return f.platform }

func (f nodeFacts) HasClaim(pattern, by string) bool {
	e := f.engine
	switch pattern {
	case "member":
		return e.view.Active(f.key)
	case "name":
		return f.Name() != ""
	}
	if uid, ok := strings.CutPrefix(pattern, "ServiceName:"); ok {
		name, err := e.serviceNameHeld(f.key, uid)
		if err != nil {
			*f.err = err
		}
		return name != ""
	}
	if !strings.HasPrefix(pattern, "label:") {
		return false
	}
	if by == selector.BySelf {
		by = e.Self()
		if f.self != "" {
			by = f.self
		}
	}
	for _, c := range e.claims {
		if c.Body.Subject != f.key || !e.view.Allows(c.Version) {
			continue
		}
		if !selector.ClaimMatches(pattern, c.Body.Claim) {
			continue
		}
		if by == c.Version.Signer {
			return true
		}
		if name, ok := strings.CutPrefix(by, selector.ByRulePrefix); ok && e.view.Active(c.Version.Signer) {
			for _, rule := range f.policy.rules {
				if rule.name != name {
					continue
				}
				allowed, err := e.matchesAccess(f.policy, rule, c.Version.Signer)
				if err != nil {
					*f.err = err
					return false
				}
				if allowed {
					return true
				}
			}
		}
	}
	return false
}

func (e *Engine) serviceNameHeld(key, uid string) (string, error) {
	owner, err := e.serviceNameClaim(key, uid)
	return owner.Name, err
}

func (e *Engine) serviceNameClaim(key, uid string) (object.Owner, error) {
	rows, err := e.db.ByKind(object.KindServiceName)
	if err != nil {
		return object.Owner{}, err
	}
	claim := "ServiceName:" + uid
	for _, row := range rows {
		if row.Tomb || !e.view.Reachable(row.Signer) {
			continue
		}
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return object.Owner{}, err
		}
		m := v.Object.Metadata
		if m.UID != uid || object.UnknownFields(&v.Object) != nil || !e.view.Allows(v) {
			continue
		}
		owner := object.Owner{Kind: object.KindServiceName, Scope: m.Scope, Name: m.Name, UID: uid}
		edges := map[string][]string{}
		founder := false
		for _, c := range e.claims {
			if c.Body.Claim != claim || !e.view.Allows(c.Version) || !slices.Contains(c.Version.Object.Metadata.Owners, owner) {
				continue
			}
			if c.Version.Signer == row.Signer && c.Body.Subject == row.Signer {
				founder = true
			}
			edges[c.Version.Signer] = append(edges[c.Version.Signer], c.Body.Subject)
		}
		if !founder {
			return object.Owner{}, nil
		}
		seen := map[string]bool{row.Signer: true}
		queue := []string{row.Signer}
		for len(queue) > 0 {
			signer := queue[0]
			queue = queue[1:]
			if signer == key {
				return owner, nil
			}
			for _, subject := range edges[signer] {
				if !seen[subject] {
					seen[subject] = true
					queue = append(queue, subject)
				}
			}
		}
	}
	return object.Owner{}, nil
}

// A listed Leave inventory still uses the creator's exact-key wildcard rule.
func (e *Engine) grantedAll(key string) bool {
	p, err := e.policy()
	if err != nil {
		return false
	}
	for _, rule := range p.rules {
		if slices.Contains(rule.kinds, object.GrantAll) && slices.Contains(rule.from.Keys, key) {
			return true
		}
	}
	return false
}
