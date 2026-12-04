package receive

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// StatusOwner owns this node's own Status objects under one name prefix
// (the part before the first dot: "program", "distribution", "x", ...).
// Wanted is given the names of the node's live Statuses under the prefix
// and returns those that should exist now. It answers from durable state
// (the store), never from a memory of what was published, so the answer
// holds across a restart. An error, ErrStatusNotReady included, leaves the
// prefix alone this time.
type StatusOwner interface {
	Wanted(names []string) (map[string]bool, error)
}

// StatusOwnerFunc is a StatusOwner from a function.
type StatusOwnerFunc func(names []string) (map[string]bool, error)

// Wanted calls f.
func (f StatusOwnerFunc) Wanted(names []string) (map[string]bool, error) { return f(names) }

// ErrStatusNotReady is a StatusOwner's answer before it can tell, as for an
// owner whose state is first computed after a start.
var ErrStatusNotReady = errors.New("receive: status owner not ready")

// statusOwners is the registry of Status owners by prefix, and what the
// last sweep found: the names to keep refreshing.
type statusOwners struct {
	mu     sync.Mutex
	owners map[string]StatusOwner
}

// SetStatusOwner registers the owner of a Status name prefix, or with nil
// removes it. Every prefix the Status name grammar allows
// (object.StatusPrefixes) needs one in a running node: SweepStatus retires
// a Status whose prefix has no owner.
func (e *Engine) SetStatusOwner(prefix string, o StatusOwner) {
	e.statusOwners.mu.Lock()
	defer e.statusOwners.mu.Unlock()
	if e.statusOwners.owners == nil {
		e.statusOwners.owners = map[string]StatusOwner{}
	}
	if o == nil {
		delete(e.statusOwners.owners, prefix)
		return
	}
	e.statusOwners.owners[prefix] = o
}

// StatusOwnerPrefixes lists the prefixes that have an owner.
func (e *Engine) StatusOwnerPrefixes() []string {
	e.statusOwners.mu.Lock()
	defer e.statusOwners.mu.Unlock()
	return slices.Sorted(maps.Keys(e.statusOwners.owners))
}

func (e *Engine) statusOwner(prefix string) StatusOwner {
	e.statusOwners.mu.Lock()
	defer e.statusOwners.mu.Unlock()
	return e.statusOwners.owners[prefix]
}

// statusPrefix is the prefix of a Status name.
func statusPrefix(name string) string {
	prefix, _, _ := strings.Cut(name, ".")
	return prefix
}

// SweepStatus tombstones every live Status this node signed that its
// prefix's owner does not want, or whose prefix has no owner, and returns
// their names. It is the one retirement of the node's own Status objects:
// a publisher only publishes, and what it stops wanting goes here, also
// after a restart that lost any memory of what was published. What the
// sweep keeps is what cleanStatus refreshes.
func (e *Engine) SweepStatus() ([]string, error) {
	e.mu.Lock()
	err := e.canSign()
	e.mu.Unlock()
	if err != nil {
		return nil, nil
	}
	self := e.Self()
	rows, err := e.db.BySigner(self)
	if err != nil {
		return nil, err
	}
	byPrefix := map[string][]string{}
	for _, row := range rows {
		if row.Kind != object.KindStatus || row.Tomb {
			continue
		}
		id, err := object.ParseKey(row.Key)
		if err != nil {
			continue
		}
		byPrefix[statusPrefix(id.Name)] = append(byPrefix[statusPrefix(id.Name)], id.Name)
	}
	keep := map[string]bool{}
	var unwanted []string
	for prefix, names := range byPrefix {
		owner := e.statusOwner(prefix)
		if owner == nil {
			unwanted = append(unwanted, names...)
			continue
		}
		wanted, err := owner.Wanted(names)
		for _, name := range names {
			switch {
			case err != nil || wanted[name]:
				keep[name] = true
			default:
				unwanted = append(unwanted, name)
			}
		}
	}
	e.mu.Lock()
	e.statusKeep = keep
	e.mu.Unlock()
	var retired []string
	var errs []error
	slices.Sort(unwanted)
	for _, name := range unwanted {
		if _, err := e.Publish(manifest(object.KindStatus, self, name, nil), true); err != nil {
			errs = append(errs, err)
			continue
		}
		retired = append(retired, name)
	}
	return retired, errors.Join(errs...)
}

// The owners of the Status prefixes the engine itself publishes. The host
// registers "program", "distribution" and "x": they follow the Programs the
// host runs, staged ones included, which the engine cannot see.
func (e *Engine) registerStatusOwners() {
	e.SetStatusOwner("node", StatusOwnerFunc(func(names []string) (map[string]bool, error) {
		return map[string]bool{"node.summary": true, GuardStatusName: true}, nil
	}))
	e.SetStatusOwner("rollout", StatusOwnerFunc(e.wantedRolloutStatus))
	e.SetStatusOwner("refused", StatusOwnerFunc(e.wantedRefusals))
}

// wantedRolloutStatus wants the Status of each Rollout this node acted on
// that is still the creator's live Rollout: one of a deleted Rollout, or of
// a Rollout replaced by a new uid, has no reader left.
func (e *Engine) wantedRolloutStatus([]string) (map[string]bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	latest, err := e.liveRollouts()
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, r := range latest {
		out[rolloutStatusName(r.Name, r.Rollout)] = true
	}
	return out, nil
}

// wantedRefusals wants a refusal Status while there is a refusal to show:
// syncRefusal would publish it, not retract it.
func (e *Engine) wantedRefusals(names []string) (map[string]bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p, err := e.policy()
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, name := range names {
		id, ok := refusalIdentity(e.Self(), name)
		if !ok {
			continue
		}
		body, err := e.refusalBody(p, id)
		if err != nil {
			return nil, err
		}
		out[name] = body.State != ""
	}
	return out, nil
}
