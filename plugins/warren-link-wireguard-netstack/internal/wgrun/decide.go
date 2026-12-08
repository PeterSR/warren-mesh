package wgrun

import (
	"sort"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
)

// View is the advert part of a store view: this node's own advert as the
// store holds it, and every other node's validated advert.
type View struct {
	Own  []byte // the body of this node's own advert, nil if none
	Ads  []wglink.Advert
	Bad  []BadAdvert
	Seen int // adverts of other nodes, valid or not
}

// BadAdvert is an advert that broke a limit and is ignored whole.
type BadAdvert struct {
	Digest string
	Err    error
}

// ReadView sorts a store view into this node's own advert and the others'.
// Entries that are not the advert Status are ignored (the watch filters them
// too; this is a cheap guard). An advert of another version is skipped without
// a complaint. Ads are sorted by node key.
func ReadView(selfNode string, entries []store.Entry, check wglink.AddrCheck) View {
	var v View
	for _, e := range entries {
		o := e.Object
		if o.Kind != "Status" || o.Metadata.Name != wglink.AdvertName || o.Metadata.Scope == "" {
			continue
		}
		if e.Signer != "" && e.Signer != o.Metadata.Scope {
			continue
		}
		if o.Metadata.Scope == selfNode {
			v.Own = []byte(o.Body)
			continue
		}
		v.Seen++
		ad, err := wglink.ParseBody(o.Metadata.Scope, o.Body, check)
		switch {
		case err == nil:
			v.Ads = append(v.Ads, ad)
		case err == wglink.ErrVersion:
		default:
			v.Bad = append(v.Bad, BadAdvert{Digest: e.Digest, Err: err})
		}
	}
	sort.Slice(v.Ads, func(i, j int) bool { return v.Ads[i].Node < v.Ads[j].Node })
	return v
}

// Publish says whether to publish the advert now, and else how long until the
// next time it may.
//
// want is the canonical body this node wants; have is its own advert in the
// store view (nil if none), so a restart that wants what the store already
// holds publishes nothing. At most one publish per min. Nothing is published
// while canPublish is false (the node is leaving or access is frozen), while one
// is in flight, or before the first view has been read.
type Publish struct {
	Now        time.Time
	Min        time.Duration
	Last       time.Time // the last publish started; zero if none
	Want, Have []byte
	CanPublish bool
	InFlight   bool
	HaveView   bool
}

// Decide is the publish rule. wait is meaningful only when now is false and
// the body differs: the time left of Min.
func (p Publish) Decide() (now bool, wait time.Duration) {
	if !p.CanPublish || p.InFlight || !p.HaveView || p.Want == nil || wglink.SameBody(p.Want, p.Have) {
		return false, 0
	}
	if !p.Last.IsZero() {
		if left := p.Min - p.Now.Sub(p.Last); left > 0 {
			return false, left
		}
	}
	return true, 0
}

// Reporter decides when to log "handshake with n of m peers": on a change of
// n or m, at most once per Every.
type Reporter struct {
	Every   time.Duration
	last    time.Time
	n, m    int
	started bool
}

// Report takes the counts now and returns whether to log them.
func (r *Reporter) Report(now time.Time, n, m int) bool {
	if r.started && r.n == n && r.m == m {
		return false
	}
	if r.started && now.Sub(r.last) < r.Every {
		return false
	}
	r.started, r.n, r.m, r.last = true, n, m, now
	return true
}

// Next is when a change held back by the rate becomes reportable; zero if
// none is held back.
func (r *Reporter) Next(n, m int) time.Time {
	if !r.started || (r.n == n && r.m == m) {
		return time.Time{}
	}
	return r.last.Add(r.Every)
}

// Once reports a key at most once per Every (flap and bad advert logs).
type Once struct {
	Every time.Duration
	seen  map[string]time.Time
}

// Allow reports whether key may be logged at now, and notes that it was.
func (o *Once) Allow(now time.Time, key string) bool {
	if o.seen == nil {
		o.seen = map[string]time.Time{}
	}
	if t, ok := o.seen[key]; ok && now.Sub(t) < o.Every {
		return false
	}
	if len(o.seen) > 4096 {
		clear(o.seen)
	}
	o.seen[key] = now
	return true
}
