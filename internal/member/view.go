// Package member derives membership and names from the pinned genesis and
// the signed evidence a node has durably accepted.
package member

import (
	"maps"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

const (
	MaxDepth     = 64
	MaxSponsored = 256
)

// Endorsement is a live, unexpired version eligible for the membership view.
type Endorsement struct {
	Version *object.Version
	Body    object.EndorsementBody
}

// Departure carries the exact digests a signer left in force.
type Departure struct {
	Inventory   map[string]bool
	Equivocated bool
}

// View is immutable after Build. A departed key may still be reachable.
type View struct {
	root       string
	depth      map[string]int
	parent     map[string]*object.Version
	admissions map[string][]Endorsement
	departures map[string]Departure
	names      map[string]string
	holders    map[string][]string
	sponsored  map[string]int
	fence      map[string]hlc.Time
}

// Build computes shortest reachable paths and counts an endorser's lowest
// (created, uid) live member endorsements before traversing its edges.
func Build(genesis *object.Version, endorsements []Endorsement, departures map[string]Departure) *View {
	v := &View{
		depth: map[string]int{}, parent: map[string]*object.Version{}, admissions: map[string][]Endorsement{},
		departures: departures, names: map[string]string{},
		holders: map[string][]string{}, sponsored: map[string]int{}, fence: map[string]hlc.Time{},
	}
	if genesis == nil || !v.eligible(genesis) {
		return v
	}
	v.root = genesis.Signer
	edges := map[string][]Endorsement{}
	selfNames := map[string]string{}
	for _, e := range endorsements {
		signer := e.Version.Signer
		if !v.eligible(e.Version) {
			continue
		}
		switch e.Body.Claim {
		case "member":
			edges[signer] = append(edges[signer], e)
		case "name":
			if signer == e.Body.Subject {
				selfNames[signer] = e.Body.Value
			}
		}
	}
	for key, list := range edges {
		slices.SortFunc(list, func(a, b Endorsement) int {
			am, bm := a.Version.Object.Metadata, b.Version.Object.Metadata
			if c := am.Created.Compare(bm.Created); c != 0 {
				return c
			}
			return strings.Compare(am.UID, bm.UID)
		})
		edges[key] = list[:min(len(list), MaxSponsored)]
		v.sponsored[key] = len(list)
	}

	v.depth[v.root] = 0
	queue := []string{v.root}
	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]
		if v.depth[key] == MaxDepth {
			continue
		}
		for _, e := range edges[key] {
			subject := e.Body.Subject
			if v.departures[subject].Equivocated {
				continue
			}
			if !v.Reachable(subject) {
				v.depth[subject] = v.depth[key] + 1
				v.parent[subject] = e.Version
				queue = append(queue, subject)
			}
			v.admissions[subject] = append(v.admissions[subject], e)
			if selfNames[subject] != "" && selfNames[subject] == e.Body.Name && v.Active(subject) {
				v.names[subject] = e.Body.Name
			}
		}
	}
	v.computeFence(edges)
	for key, name := range v.names {
		v.holders[name] = append(v.holders[name], key)
	}
	for _, keys := range v.holders {
		slices.Sort(keys)
	}
	return v
}

// Fence is the key's admission fence: the minimum, over every live
// admission path from the root, of the latest endorsement `created` along
// the path. Extra paths can only lower it, and losing every path or
// re-creating the last one is what raises it. It is zero for the root and
// for unreachable keys. A request signed at or before it predates the
// current admission.
func (v *View) Fence(key string) hlc.Time { return v.fence[key] }

func (v *View) eligible(o *object.Version) bool {
	d, left := v.departures[o.Signer]
	return !left || (!d.Equivocated && d.Inventory[o.Digest.String()])
}

// Reachable reports whether key has a live path from genesis.
func (v *View) Reachable(key string) bool { _, ok := v.depth[key]; return ok }

// Active reports whether key is reachable and has never left.
func (v *View) Active(key string) bool { return v.Reachable(key) && !v.Left(key) }

// Left reports whether key has a durable Leave.
func (v *View) Left(key string) bool { _, ok := v.departures[key]; return ok }

// Listed reports whether a non-equivocating leaver kept this exact digest.
func (v *View) Listed(key, digest string) bool {
	d := v.departures[key]
	return !d.Equivocated && d.Inventory[digest]
}

// Allows reports whether a version is effective for its signer.
func (v *View) Allows(o *object.Version) bool {
	return v.Reachable(o.Signer) && v.eligible(o)
}

// Keys returns a sorted copy of the reachable keys.
func (v *View) Keys() []string {
	keys := make([]string, 0, len(v.depth))
	for key := range v.depth {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// HasAdmission reports whether a particular member endorsement counts on a
// reachable path, including the sponsor and depth limits.
func (v *View) HasAdmission(subject string, digest object.Digest) bool {
	return slices.ContainsFunc(v.admissions[subject], func(e Endorsement) bool {
		return e.Version.Digest == digest
	})
}

// NameReserved includes admissions whose self-name has not arrived yet.
func (v *View) NameReserved(name, except string) bool {
	for subject, grants := range v.admissions {
		if subject != except && v.Active(subject) && slices.ContainsFunc(grants, func(e Endorsement) bool {
			return e.Body.Name == name
		}) {
			return true
		}
	}
	return false
}

// AdmissionPath returns a live path ending in an admission for this name.
func (v *View) AdmissionPath(key, name string) ([]object.Envelope, bool) {
	grant := v.admission(key, name)
	if grant == nil {
		return nil, false
	}
	path, _ := v.Path(grant.Version.Signer)
	return append(path, pathEnvelope(grant.Version)), true
}

// AdmittedBy is the key that signed the member endorsement AdmissionPath ends
// with, that is the node that admitted key under name.
func (v *View) AdmittedBy(key, name string) (string, bool) {
	grant := v.admission(key, name)
	if grant == nil {
		return "", false
	}
	return grant.Version.Signer, true
}

func (v *View) admission(key, name string) *Endorsement {
	if !v.Active(key) {
		return nil
	}
	for i, grant := range v.admissions[key] {
		if grant.Body.Name != name {
			continue
		}
		signer := grant.Version.Signer
		var cycle bool
		for ancestor := signer; ancestor != v.root; ancestor = v.parent[ancestor].Signer {
			if ancestor == key {
				cycle = true
				break
			}
		}
		if !cycle {
			return &v.admissions[key][i]
		}
	}
	return nil
}

// Name returns a key's unambiguous admitted name.
func (v *View) Name(key string) string {
	name := v.names[key]
	if len(v.holders[name]) == 1 {
		return name
	}
	return ""
}

// NameHolders returns the active holders of name, including collisions.
func (v *View) NameHolders(name string) []string { return slices.Clone(v.holders[name]) }

// NameConflicts returns the names that cannot resolve to a single key.
func (v *View) NameConflicts() map[string][]string {
	out := map[string][]string{}
	for name, holders := range v.holders {
		if len(holders) > 1 {
			out[name] = slices.Clone(holders)
		}
	}
	return out
}

// Sponsored counts the live member endorsements signed by key.
func (v *View) Sponsored(key string) int { return v.sponsored[key] }

// Path returns the endorsements from genesis to key, excluding genesis.
func (v *View) Path(key string) ([]object.Envelope, bool) {
	if !v.Reachable(key) {
		return nil, false
	}
	var path []object.Envelope
	for key != v.root {
		e := v.parent[key]
		path = append(path, pathEnvelope(e))
		key = e.Signer
	}
	slices.Reverse(path)
	return path, true
}

func pathEnvelope(v *object.Version) object.Envelope {
	env := v.Envelope
	if env.OpSig != nil {
		sig := *env.OpSig
		env.OpSig = &sig
	}
	return env
}

// CanSponsor also enforces the maximum depth of a newly admitted path.
func (v *View) CanSponsor(key string) bool {
	return v.Active(key) && v.depth[key] < MaxDepth && v.Sponsored(key) < MaxSponsored
}

// computeFence runs a minimax relaxation over the live member edges from the
// root, one round per hop and at most MaxDepth rounds, so a path longer than
// the accepted depth never lowers a fence. After each round a key holds the
// least bottleneck over paths of at most that many hops. The result depends
// only on the set of endorsements, not on traversal order or ties.
func (v *View) computeFence(edges map[string][]Endorsement) {
	cur := map[string]hlc.Time{v.root: {}}
	for range MaxDepth {
		next := maps.Clone(cur)
		changed := false
		for key, base := range cur {
			for _, e := range edges[key] {
				subject := e.Body.Subject
				if subject == v.root || v.departures[subject].Equivocated {
					continue
				}
				c := e.Version.Object.Metadata.Created
				if base.Compare(c) > 0 {
					c = base
				}
				if old, ok := next[subject]; !ok || c.Compare(old) < 0 {
					next[subject] = c
					changed = true
				}
			}
		}
		cur = next
		if !changed {
			break
		}
	}
	delete(cur, v.root)
	v.fence = cur
}
