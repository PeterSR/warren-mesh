package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// ChangeResult identifies a submitted request and, if available, its target
// decision. Commands return earlier results even when a later request fails.
type ChangeResult struct {
	Identity object.Identity
	Digest   string
	Decision RequestResult
	// Guard is the lockout guard the commit opened, as last seen.
	Guard *receive.GuardInfo
}

// ApplyOn implements the apply --node path for decoded manifests.
func (n *Node) ApplyOn(ctx context.Context, node string, objects []object.Object) ([]ChangeResult, error) {
	target, err := n.target(node)
	if err != nil {
		return nil, err
	}
	ordered := slices.Clone(objects)
	seen := map[object.Identity]bool{}
	for i := range ordered {
		o := &ordered[i]
		id, err := targetIdentity(target, o.Identity())
		if err != nil {
			return nil, err
		}
		o.Metadata.Scope = target
		if seen[id] {
			return nil, fmt.Errorf("peer: apply repeats %s", id)
		}
		seen[id] = true
		if group, _ := object.Group(o.Kind); o.APIVersion != group || o.Metadata.Owners != nil || len(o.Body) != 0 {
			return nil, fmt.Errorf("peer: invalid apply manifest for %s", id)
		}
		for key := range o.Metadata.Annotations {
			if strings.HasPrefix(key, object.AnnPrefix) && key != object.AnnGuard {
				return nil, fmt.Errorf("peer: apply manifest carries reserved annotation %q", key)
			}
		}
		if err := object.UnknownFields(o); err != nil {
			return nil, err
		}
	}
	slices.SortStableFunc(ordered, func(a, b object.Object) int {
		return object.ApplyRank(a.Kind) - object.ApplyRank(b.Kind)
	})
	var out []ChangeResult
	for _, o := range ordered {
		base, err := n.targetBase(ctx, o.Identity())
		if err != nil {
			return out, err
		}
		result, err := n.submit(ctx, o, false, base)
		out = append(out, result)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

// DeleteOn implements delete --node. It sends tombstones in reverse apply
// order and waits for each decision before signing the next request.
func (n *Node) DeleteOn(ctx context.Context, node string, ids []object.Identity) ([]ChangeResult, error) {
	target, err := n.target(node)
	if err != nil {
		return nil, err
	}
	ordered := make([]object.Identity, len(ids))
	seen := map[object.Identity]bool{}
	for i, id := range ids {
		ordered[i], err = targetIdentity(target, id)
		if err != nil {
			return nil, err
		}
		if seen[ordered[i]] {
			return nil, fmt.Errorf("peer: delete repeats %s", ordered[i])
		}
		seen[ordered[i]] = true
	}
	slices.SortStableFunc(ordered, func(a, b object.Identity) int { return object.ApplyRank(b.Kind) - object.ApplyRank(a.Kind) })
	var out []ChangeResult
	for _, id := range ordered {
		base, err := n.targetBase(ctx, id)
		if err != nil {
			return out, err
		}
		result, err := n.deleteOn(ctx, id, base)
		out = append(out, result)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

// DeleteByOn lists the target's signed objects and submits tombstones only
// for live deployments attributed to key. Each tombstone uses its observed
// base, so an intervening replacement cannot be deleted.
func (n *Node) DeleteByOn(ctx context.Context, node, key string) ([]ChangeResult, error) {
	target, err := n.target(node)
	if err != nil {
		return nil, err
	}
	if err := object.CanonicalKey(key); err != nil {
		return nil, err
	}
	objects, err := n.targetDeployments(ctx, target, key)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(objects, func(a, b *object.Version) int {
		if c := object.ApplyRank(b.Object.Kind) - object.ApplyRank(a.Object.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Key(), b.Key())
	})
	var out []ChangeResult
	for _, v := range objects {
		result, err := n.deleteOn(ctx, v.Object.Identity(), observedBase(v))
		out = append(out, result)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

func (n *Node) deleteOn(ctx context.Context, id object.Identity, base receive.RequestBase) (ChangeResult, error) {
	group, _ := object.Group(id.Kind)
	o := object.Object{APIVersion: group, Kind: id.Kind, Metadata: object.Metadata{Scope: id.Scope, Name: id.Name}}
	return n.submit(ctx, o, true, base)
}

// StopOn and StartOn implement stop/start --node as enabled-only Program
// requests. A Program already in the desired state needs no request.
func (n *Node) StopOn(ctx context.Context, node, program string) (ChangeResult, error) {
	return n.enabledOn(ctx, node, program, false)
}

func (n *Node) StartOn(ctx context.Context, node, program string) (ChangeResult, error) {
	return n.enabledOn(ctx, node, program, true)
}

func (n *Node) enabledOn(ctx context.Context, node, program string, enabled bool) (ChangeResult, error) {
	target, err := n.target(node)
	if err != nil {
		return ChangeResult{}, err
	}
	id, err := targetIdentity(target, object.Identity{Kind: object.KindProgram, Name: program})
	if err != nil {
		return ChangeResult{}, err
	}
	base, err := n.targetBase(ctx, id)
	if err != nil {
		return ChangeResult{}, err
	}
	if base.Version == nil || base.Tombstone {
		return ChangeResult{}, fmt.Errorf("peer: %s has no live Program", id)
	}
	o := base.Version.Object
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(o.Spec, &spec); err != nil {
		return ChangeResult{}, err
	}
	was := true
	if value := spec["enabled"]; value != nil {
		if err := json.Unmarshal(value, &was); err != nil {
			return ChangeResult{}, err
		}
	}
	if was == enabled {
		return ChangeResult{Identity: id}, nil
	}
	spec["enabled"] = json.RawMessage(strconv.FormatBool(enabled))
	o.Spec, err = json.Marshal(spec)
	if err != nil {
		return ChangeResult{}, err
	}
	return n.submit(ctx, o, false, base)
}

func (n *Node) target(node string) (string, error) {
	view := n.engine.State().Members
	if object.CanonicalKey(node) != nil {
		holders := view.NameHolders(node)
		if len(holders) != 1 {
			return "", fmt.Errorf("peer: node %q has no unique active key", node)
		}
		node = holders[0]
	}
	if node == n.engine.Self() || !view.Active(node) {
		return "", fmt.Errorf("peer: remote target %s is not an active peer", node)
	}
	return node, nil
}

func targetIdentity(target string, id object.Identity) (object.Identity, error) {
	if !object.NodeScoped(id.Kind) || (id.Scope != "" && id.Scope != target) {
		return id, fmt.Errorf("peer: %s is outside target %s", id, target)
	}
	id.Scope = target
	return id, object.ValidName(id.Kind, id.Name)
}

func (n *Node) targetBase(ctx context.Context, id object.Identity) (receive.RequestBase, error) {
	target := id.Scope
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return receive.RequestBase{}, err
	}
	p, err := n.fetch(ctx, client, url.Values{"key": {id.Key()}, "signer": {target}}, target)
	if err != nil {
		return receive.RequestBase{}, err
	}
	if p.Pruned != nil {
		m := p.Pruned
		_, err := object.ParseDigest(m.Digest)
		if err != nil || m.Created.IsZero() || m.UID != object.UID(id.Kind, id.Scope, id.Name, m.Created) {
			return receive.RequestBase{}, errors.New("peer: invalid target prune marker")
		}
		return receive.RequestBase{Digest: m.Digest, UID: m.UID, Created: m.Created, Tombstone: true}, nil
	}
	if len(p.Objects) == 0 {
		return receive.RequestBase{Digest: object.BaseNone}, nil
	}
	v, err := object.Decode(p.Objects[0])
	if err != nil || len(p.Objects) != 1 || v.Mesh != n.engine.State().Mesh || v.Signer != target || v.Key() != id.Key() {
		return receive.RequestBase{}, errors.New("peer: invalid target base")
	}
	return observedBase(v), nil
}

func observedBase(v *object.Version) receive.RequestBase {
	return receive.RequestBase{Digest: v.Digest.String(), UID: v.Object.Metadata.UID, Created: v.Object.Metadata.Created,
		Tombstone: v.Deleted, Version: v}
}

func (n *Node) targetDeployments(ctx context.Context, target, key string) ([]*object.Version, error) {
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return nil, err
	}
	latest := map[string]*object.Version{}
	epoch := ""
	var cursor int64
	for {
		p, err := n.fetch(ctx, client, url.Values{"since": {strconv.FormatInt(cursor, 10)}, "epoch": {epoch}}, target)
		if err != nil {
			return nil, err
		}
		if epoch != p.Epoch {
			clear(latest)
			cursor = 0
		}
		if p.Next < cursor || (p.More && p.Next == cursor) {
			return nil, errors.New("peer: target export did not advance")
		}
		mesh := n.engine.State().Mesh
		for _, raw := range p.Objects {
			v, err := object.Decode(raw)
			if err == nil && v.Mesh == mesh && v.Signer == target && v.Role() == object.RoleCommitted {
				latest[v.Key()] = v
			}
		}
		if !p.More {
			var out []*object.Version
			for _, v := range latest {
				if !v.Deleted && v.Object.Metadata.Annotations[object.AnnBy] == key {
					out = append(out, v)
				}
			}
			return out, nil
		}
		epoch, cursor = p.Epoch, p.Next
	}
}

func (n *Node) submit(ctx context.Context, o object.Object, deleted bool, base receive.RequestBase) (ChangeResult, error) {
	id := o.Identity()
	result := ChangeResult{Identity: id}
	if err := ctx.Err(); err != nil {
		return result, err
	}

	request, err := n.engine.SubmitRequest(o, deleted, base)
	if err != nil {
		return result, err
	}
	result.Digest = request.Digest.String()
	for {
		decision, err := n.RequestOutcome(ctx, id.Scope, result.Digest)
		if err == nil {
			result.Decision = decision
			switch {
			case decision.Outcome == store.OutcomeCommitted:
				return n.awaitGuard(ctx, id.Scope, result)
			case store.FinalOutcome(decision.Outcome):
				return result, fmt.Errorf("%s: %s", id, decision.Outcome)
			}
		} else {
			var coded *upgrade.Error
			if errors.As(err, &coded) && !upgrade.IsCode(err, "no-request") && !upgrade.IsCode(err, "not-member") &&
				!upgrade.IsCode(err, "not-available") {
				return result, err
			}
			// No pipe to the target now (a guarded change can take it
			// out of reach until its guard rolls back): keep asking.
			if clock, err := n.engine.Store().PeerClock(id.Scope); err == nil {
				targetWall := n.engine.Now().Add(clock.Offset)
				if clock.Offset < 0 && time.Unix(0, request.HLC.Wall).After(targetWall.Add(time.Minute)) {
					return result, fmt.Errorf("target clock is behind yours by %s", (-clock.Offset).Round(time.Second))
				}
			}
		}
		if !waitFor(ctx, 100*time.Millisecond) {
			return result, ctx.Err()
		}
	}
}

// awaitGuard waits until a guard the committed request opened is confirmed
// (this node's Warren confirms it over a fresh pipe) or rolled back. A
// commit without a guard returns at once. While the guard is open the
// target may be out of reach (a bad Link): the wait continues until ctx
// ends.
func (n *Node) awaitGuard(ctx context.Context, target string, result ChangeResult) (ChangeResult, error) {
	for {
		guards, err := n.Guards(ctx, target, result.Digest)
		if err == nil {
			if len(guards) == 0 {
				return result, nil
			}
			g := guards[0]
			result.Guard = &g
			switch g.State {
			case store.GuardConfirmed:
				return result, nil
			case store.GuardRolledBack:
				return result, fmt.Errorf("%s: the lockout guard rolled the change back: %s", result.Identity, g.Reason)
			}
		}
		if !waitFor(ctx, 250*time.Millisecond) {
			if result.Guard != nil {
				return result, fmt.Errorf("%s: committed; the lockout guard is still %s", result.Identity, result.Guard.State)
			}
			return result, ctx.Err()
		}
	}
}
