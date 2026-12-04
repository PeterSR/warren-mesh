package object

import (
	"bytes"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
)

// Rank is a version's position in the total order of versions of one
// (identity, signer): higher seq wins, then higher hlc, then the higher
// digest (compared as bytes). Digests are collision resistant, so two
// distinct versions never tie, and every node picks the same winner whatever
// order versions arrive in. Seq is capped at MaxSeq.
type Rank struct {
	Seq    uint64
	HLC    hlc.Time
	Digest Digest
}

// Compare returns -1, 0 or 1 as r orders before, equal to or after o.
func (r Rank) Compare(o Rank) int {
	switch {
	case r.Seq != o.Seq:
		if r.Seq < o.Seq {
			return -1
		}
		return 1
	case r.HLC != o.HLC:
		return r.HLC.Compare(o.HLC)
	}
	return bytes.Compare(r.Digest[:], o.Digest[:])
}

// Beats reports whether r wins over the stored rank o.
func (r Rank) Beats(o Rank) bool { return r.Compare(o) > 0 }

// Best returns the winning version of vs, or nil if empty. All of vs should
// be versions of one identity by one signer.
func Best(vs []*Version) *Version {
	var best *Version
	for _, v := range vs {
		if best == nil || v.Rank().Beats(best.Rank()) {
			best = v
		}
	}
	return best
}

// UIDChanged reports whether next starts a new uid compared with the stored
// version of the same (identity, signer). The old uid ends: claims and owners
// bound to it are void, in whichever order the versions arrive.
func UIDChanged(stored, next *Version) bool {
	return stored.Object.Metadata.UID != next.Object.Metadata.UID
}
