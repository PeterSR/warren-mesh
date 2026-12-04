package receive

import (
	"encoding/json"
	"errors"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

const (
	PageObjects = 128
	PageBytes   = 1 << 20
	pageScan    = 256
)

// ExportPage is a bounded section of the local store for an authorized peer.
type ExportPage struct {
	Next    int64
	More    bool
	Objects []object.Envelope
	Pruned  *store.Pruned
}

// Export returns a page and the caller's current membership incarnation.
// The host supplies its relay setting and the incarnation in the requested
// epoch. A mismatched incarnation starts at the beginning.
func (e *Engine) Export(peer string, relay bool, since int64, incarnation, exportEpoch uint64, key, signer string) (ExportPage, uint64, uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var p ExportPage
	if e.fault != nil {
		return p, 0, 0, e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) || !e.view.Active(peer) {
		return p, 0, 0, ErrNotMember
	}
	current := e.incarnation[peer]
	if incarnation != current || exportEpoch != e.exportEpoch {
		since = 0
	}
	p.Next = since
	var rows []*store.Stored
	var rev int64
	if key != "" {
		row, err := e.db.Version(key, signer)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return p, current, e.exportEpoch, e.failed(err)
		}
		if row != nil {
			rows = append(rows, row)
		} else if id, err := object.ParseKey(key); err == nil && object.NodeScoped(id.Kind) && id.Scope == e.Self() && signer == e.Self() {
			p.Pruned, err = e.db.Pruned(key)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return p, current, e.exportEpoch, e.failed(err)
			}
		}
	} else {
		var err error
		rows, rev, err = e.db.SinceRevision(since, pageScan)
		if err != nil {
			return p, current, e.exportEpoch, e.failed(err)
		}
	}
	bytes := 0
	p.More = key == "" && len(rows) == pageScan
	for _, row := range rows {
		if relay || row.Signer == e.Self() || row.Signer == peer {
			envelopes, err := e.exportRow(row)
			if err != nil {
				return p, current, e.exportEpoch, e.failed(err)
			}
			size := 0
			for _, env := range envelopes {
				b, err := json.Marshal(env)
				if err != nil {
					return p, current, e.exportEpoch, e.failed(err)
				}
				size += len(b) + 1
			}
			if len(p.Objects)+len(envelopes) > PageObjects || bytes+size > PageBytes-4096 {
				p.More = true
				break
			}
			bytes += size
			p.Objects = append(p.Objects, envelopes...)
		}
		if key == "" {
			p.Next = row.Rev
		}
	}
	if key == "" && !p.More {
		p.Next = max(p.Next, rev)
	}
	return p, current, e.exportEpoch, nil
}

func (e *Engine) exportRow(row *store.Stored) ([]object.Envelope, error) {
	digests := []string{row.Digest}
	if row.Kind == object.KindLeave {
		q, err := e.db.Equivocation(row.Signer)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return nil, err
		}
		if err == nil {
			digests = []string{q.A, q.B}
		}
	} else if e.view.Left(row.Signer) && !e.view.Listed(row.Signer, row.Digest) {
		return nil, nil
	}
	var out []object.Envelope
	for _, digest := range digests {
		v, err := e.db.Blob(digest)
		if err != nil {
			return nil, err
		}
		if v.Role() == object.RoleRequest && (object.RequestDroppable(v, e.now()) || v.HLC.Wall < e.requestCutoff) {
			named, err := e.db.RequestNamed(v.Key(), digest)
			if err != nil {
				return nil, err
			}
			if !named {
				continue
			}
		}
		out = append(out, v.Envelope)
	}
	return out, nil
}

// Channel returns the active authorization and incarnation for a peer
// channel, together with the signal that invalidates this observation.
func (e *Engine) Channel(peer string) (incarnation, exportEpoch uint64, allowed bool, changed <-chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.incarnation[peer], e.exportEpoch, e.fault == nil && e.departure == "" &&
		e.view.Active(e.Self()) && e.view.Active(peer), e.changed
}
