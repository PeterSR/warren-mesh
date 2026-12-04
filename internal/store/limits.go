package store

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Limits are the store quotas.
type Limits struct {
	SignerBytes      int64 // payload bytes per signer
	SignerVersions   int   // live versions per signer
	SignerTombstones int   // remote signers' tombstones (Endorsement tombstones excepted)
	StoreBytes       int64 // all retained payloads
	ReserveBytes     int64 // the last part of StoreBytes only security content may use

	ParkedPerSigner  int
	ParkedRows       int
	ParkedBytes      int64
	ParkedUnknownAll int // rows for all unknown signers together

	UnknownLeaveProofs int   // signed Leaves, including both sides of equivocations
	UnknownLeaveBytes  int64 // bytes of those payloads

	UnknownTombstones     int   // endorsement tombstones of never-known signers
	UnknownTombstoneBytes int64 // bytes of those payloads
}

// DefaultLimits returns the default store quotas.
func DefaultLimits() Limits {
	return Limits{
		SignerBytes: 8 << 20, SignerVersions: 2000, SignerTombstones: 2000,
		StoreBytes: 64 << 20, ReserveBytes: 4 << 20,
		ParkedPerSigner: 100, ParkedRows: 2000, ParkedBytes: 16 << 20, ParkedUnknownAll: 100,
		UnknownLeaveProofs: 512, UnknownLeaveBytes: 2 << 20,
		UnknownTombstones: 512, UnknownTombstoneBytes: 2 << 20,
	}
}

// prepare validates m before anything is journaled: the shape, signatures
// and structure of every version, the generation's before digests, and the
// quotas. It assigns Gen and At. An error here leaves no trace.
func (s *Store) prepare(m *Mutation) error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: %s", ErrBadMutation, fmt.Sprintf(format, a...))
	}
	if m.DeleteAppliedBy != "" && object.CanonicalKey(m.DeleteAppliedBy) != nil {
		return bad("delete-by needs a canonical key")
	}
	for k := range m.Meta {
		if managedMeta[k] || k == "" {
			return bad("meta key %q is managed by the store", k)
		}
		if digest, ok := strings.CutPrefix(k, AppliedMetaPrefix); ok {
			if err := checkApplied(digest, m.Meta[k]); err != nil {
				return bad("%v", err)
			}
		}
		if attempt, ok := strings.CutPrefix(k, GuardMetaPrefix); ok {
			if err := checkGuard(attempt, m.Meta[k]); err != nil {
				return bad("%v", err)
			}
		}
		if key, ok := strings.CutPrefix(k, RolloutMetaPrefix); ok {
			if err := checkRollout(key, m.Meta[k]); err != nil {
				return bad("%v", err)
			}
		}
	}
	if m.SeqBlock > object.MaxSeq {
		return bad("seq block beyond 2^40")
	}
	if m.SeqBlock != 0 && m.SeqBlock < s.seqReserved {
		return bad("seq block %d below the reserved %d", m.SeqBlock, s.seqReserved)
	}
	parsed := make([]*object.Version, len(m.Versions))
	byDigest := map[string]*object.Version{}
	for i, p := range m.Versions {
		v, err := object.ParseVersion(p.Envelope)
		if err != nil {
			return fmt.Errorf("%w: version %d: %v", ErrBadMutation, i, err)
		}
		if err := v.Verify(); err != nil {
			return fmt.Errorf("%w: version %d: %v", ErrBadMutation, i, err)
		}
		parsed[i] = v
		byDigest[v.Digest.String()] = v
	}
	if len(m.Changes) == 0 && (m.Principal != "" || m.Reason != "" || m.Attempt != "") {
		return bad("generation metadata without changes")
	}
	if len(m.Changes) == 0 {
		m.Gen = 0
	}
	if len(m.Changes) > 0 {
		if m.Principal == "" || m.Reason == "" {
			return bad("a generation needs a principal and a reason")
		}
		seen := map[string]bool{}
		for _, c := range m.Changes {
			if seen[c.Key] {
				return bad("generation changes %s twice", c.Key)
			}
			seen[c.Key] = true
			v := byDigest[c.After]
			if v == nil {
				return bad("change of %s names an after digest that is not among the versions", c.Key)
			}
			if v.Key() != c.Key || v.Signer != s.opts.Self || v.Role() != object.RoleCommitted {
				return bad("after version of %s is not this node's committed version", c.Key)
			}
			// The after version must be what ends up stored: no other version
			// of the same (key, signer) in this mutation may win over it, or
			// its blob would be dropped and the committed row would dangle.
			for _, o := range parsed {
				if o != v && o.Key() == v.Key() && o.Signer == v.Signer && o.Rank().Beats(v.Rank()) {
					return bad("a better own version of %s in the same mutation outranks the after version", c.Key)
				}
			}
			base, err := s.baseLocked(c.Key)
			if err != nil {
				return err
			}
			if base != c.Before {
				return fmt.Errorf("%w: %s is at %q, not %q", ErrStale, c.Key, base, c.Before)
			}
			var curDigest, curHLC string
			var curSeq uint64
			err = s.db.QueryRow(`SELECT digest, seq, hlc FROM versions WHERE key=? AND signer=?`, c.Key, s.opts.Self).Scan(&curDigest, &curSeq, &curHLC)
			if err == nil {
				cr, rerr := rowRank(curSeq, curHLC, curDigest)
				if rerr != nil {
					return rerr
				}
				if !v.Rank().Beats(cr) {
					return fmt.Errorf("%w: own version of %s does not beat the stored one", ErrStale, c.Key)
				}
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if skip, err := prunedSkip(s.db, s.opts.Self, v); err != nil {
				return err
			} else if skip {
				return fmt.Errorf("%w: own version of %s is at or below its prune marker", ErrStale, c.Key)
			}
		}
	}
	// An own committed-role version may replace the stored (key, self) row only
	// through a generation: otherwise the committed row would point at a
	// version whose blob was just dropped.
	changed := map[string]bool{}
	for _, c := range m.Changes {
		changed[c.Key] = true
	}
	for _, v := range parsed {
		if v.Signer != s.opts.Self || v.Role() != object.RoleCommitted || changed[v.Key()] {
			continue
		}
		var n int
		if err := s.db.QueryRow(`SELECT count(*) FROM committed WHERE key=?`, v.Key()).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		// Only a version that would actually replace the stored one is a
		// problem; a version that loses the order or sits below a prune
		// marker is a no-op, as for any signer.
		var curDigest, curHLC string
		var curSeq uint64
		err := s.db.QueryRow(`SELECT digest, seq, hlc FROM versions WHERE key=? AND signer=?`, v.Key(), s.opts.Self).Scan(&curDigest, &curSeq, &curHLC)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		cr, err := rowRank(curSeq, curHLC, curDigest)
		if err != nil {
			return err
		}
		if !v.Rank().Beats(cr) {
			continue
		}
		if skip, err := prunedSkip(s.db, s.opts.Self, v); err != nil {
			return err
		} else if skip {
			continue
		}
		return bad("own version of %s would replace the stored committed version without a generation change", v.Key())
	}
	for _, o := range m.Outcomes {
		if o.Outcome != OutcomeCommitted {
			return bad("only committed outcomes are journaled, got %q", o.Outcome)
		}
		if len(m.Changes) != 1 || len(m.Outcomes) != 1 {
			return bad("a committed request needs one outcome and one change")
		}
		change := m.Changes[0]
		v := byDigest[change.After]
		if o.Key != change.Key || o.Signer == s.Self() || o.Signer != m.Principal ||
			v.Object.Metadata.Annotations[object.AnnRequest] != o.Digest {
			return bad("committed outcome does not match the generation")
		}
		best, err := s.Version(o.Key, o.Signer)
		if errors.Is(err, ErrNotFound) || (err == nil && best.Digest != o.Digest) {
			return fmt.Errorf("%w: committed request is no longer the stored winner", ErrStale)
		}
		if err != nil {
			return err
		}
		result, err := s.Request(o.Digest)
		if err == nil && FinalOutcome(result.Outcome) {
			return fmt.Errorf("%w: request already decided", ErrStale)
		}
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	for _, d := range append(append([]string{}, m.Retain...), m.Release...) {
		if _, err := object.ParseDigest(d); err != nil {
			return bad("retain/release digest: %v", err)
		}
	}
	for _, d := range m.Retain {
		// The blob must exist, or be stored by this mutation (then storing
		// the version and retaining it is one entry).
		if _, ok := byDigest[d]; ok {
			continue
		}
		var n int
		if err := s.db.QueryRow(`SELECT count(*) FROM blobs WHERE digest=?`, d).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			return bad("retain of %s: no such blob", d)
		}
	}
	releases := map[string]int{}
	for _, d := range m.Release {
		releases[d]++
	}
	for d, n := range releases {
		have := 0
		if err := s.db.QueryRow(`SELECT COALESCE((SELECT retains FROM blobs WHERE digest=?),0)`, d).Scan(&have); err != nil {
			return err
		}
		for _, r := range m.Retain {
			if r == d {
				have++
			}
		}
		if n > have {
			return bad("release of %s without a matching retain", d)
		}
	}
	for _, r := range m.Removals {
		id, err := object.ParseKey(r.Key)
		if err != nil {
			return bad("removal key: %v", err)
		}
		if id.Kind == object.KindLeave && !r.Forget {
			return bad("cannot remove a Leave")
		}
		if r.Forget {
			// Forgetting a Leave is only retention of a never-known
			// signer's proof, and it must request the refill.
			if id.Kind != object.KindLeave {
				return bad("forget applies only to a Leave")
			}
			if r.Signer == s.opts.Self {
				return bad("cannot forget the node's own Leave")
			}
			if _, known, err := getMeta(s.db, KnownMemberPrefix+r.Signer); err != nil {
				return err
			} else if known {
				return bad("cannot forget the Leave of a known member")
			}
			if m.Meta[UnknownRefillKey] == "" {
				return bad("forgetting a Leave must set the unknown-evidence refill")
			}
		}
		if r.Signer == "" {
			return bad("removal of %s needs a signer", r.Key)
		}
		for _, c := range m.Changes {
			if c.Key == r.Key && r.Signer == s.opts.Self {
				return bad("removal and change of %s in one mutation", r.Key)
			}
		}
		for _, v := range parsed {
			if v.Key() == r.Key && v.Signer == r.Signer {
				return bad("removal and version of %s by %s in one mutation", r.Key, r.Signer)
			}
		}
		if p := r.Pruned; p != nil {
			if !object.IsBase32ID(p.UID) || p.Seq < 1 {
				return bad("prune marker of %s: bad uid or seq", r.Key)
			}
			if _, err := hlc.Parse(p.Created); err != nil {
				return bad("prune marker of %s: created: %v", r.Key, err)
			}
			if _, err := object.ParseDigest(p.Digest); err != nil {
				return bad("prune marker of %s: %v", r.Key, err)
			}
		}
	}
	for _, e := range m.Evicted {
		if _, err := object.ParseKey(e.Key); err != nil || e.Signer == "" || e.Seq < 1 {
			return bad("evicted record %q needs a key, signer and seq", e.Key)
		}
		if _, err := hlc.Parse(e.HLC); err != nil {
			return bad("evicted record %s: hlc: %v", e.Key, err)
		}
		if _, err := object.ParseDigest(e.Digest); err != nil {
			return bad("evicted record %s: %v", e.Key, err)
		}
	}
	for _, l := range m.Leaves {
		if _, err := object.ParseDigest(l.Digest); err != nil || l.Signer == "" {
			return bad("leave row needs a signer and a digest")
		}
	}
	for _, q := range m.Equivocations {
		if q.Signer == "" || q.A == "" || q.B == "" {
			return bad("equivocation needs a signer and two digests")
		}
	}
	for _, x := range m.Expiries {
		if _, err := object.ParseDigest(x.Endorsement); err != nil {
			return bad("expiry: %v", err)
		}
	}
	for _, c := range m.Changes {
		if _, err := object.ParseKey(c.Key); err != nil {
			return bad("change key: %v", err)
		}
		if c.Before != "" {
			if _, err := object.ParseDigest(c.Before); err != nil {
				return bad("change before: %v", err)
			}
		}
	}
	if err := s.checkLimits(m, parsed); err != nil {
		return err
	}
	if len(m.Changes) > 0 {
		var maxGen uint64
		if err := s.db.QueryRow(`SELECT COALESCE(MAX(gen),0) FROM generations`).Scan(&maxGen); err != nil {
			return err
		}
		m.Gen = maxGen + 1
	}
	m.At = s.opts.Now().UnixNano()
	return nil
}

// baseLocked is the current base of an identity for a request or a
// generation: the committed digest (tombstones included), else the prune
// marker's digest, else "" (none).
func (s *Store) baseLocked(key string) (string, error) {
	var d string
	err := s.db.QueryRow(`SELECT digest FROM committed WHERE key=?`, key).Scan(&d)
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	err = s.db.QueryRow(`SELECT digest FROM pruned WHERE key=?`, key).Scan(&d)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return d, err
}

type usage struct {
	bytes int64
	live  int
	tomb  int // tombstones that count toward the cap
}

type slot struct {
	exists bool
	rank   object.Rank
	size   int64
	digest string
	tomb   bool
	capped bool // counts toward the tombstone cap
}

// checkLimits applies the quotas of 1.8 to the versions m would store.
func (s *Store) checkLimits(m *Mutation, parsed []*object.Version) error {
	lim := s.opts.Limits
	usages := map[string]*usage{}
	slots := map[[2]string]*slot{}
	type blobUse struct{ refs, retains int }
	blobs := map[string]*blobUse{}
	addRetains := map[string]int{}
	for _, digest := range m.Retain {
		addRetains[digest]++
	}
	getBlob := func(digest string) (*blobUse, error) {
		if b := blobs[digest]; b != nil {
			return b, nil
		}
		b := &blobUse{}
		err := s.db.QueryRow(`SELECT refs,retains FROM blobs WHERE digest=?`, digest).Scan(&b.refs, &b.retains)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if err == nil {
			b.retains += addRetains[digest]
		}
		blobs[digest] = b
		return b, nil
	}
	var total int64
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(size),0) FROM blobs`).Scan(&total); err != nil {
		return err
	}
	getUsage := func(signer string) (*usage, error) {
		if u, ok := usages[signer]; ok {
			return u, nil
		}
		u := &usage{}
		// The Leave uses store space but must not consume capacity for
		// its own inventory.
		err := s.db.QueryRow(`SELECT COALESCE(SUM(CASE WHEN v.kind<>'Leave' THEN b.size ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN v.tomb=0 AND v.kind<>'Leave' THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN v.tomb=1 AND v.kind<>'Endorsement' THEN 1 ELSE 0 END),0)
			FROM versions v JOIN blobs b ON b.digest=v.digest WHERE v.signer=?`, signer).Scan(&u.bytes, &u.live, &u.tomb)
		usages[signer] = u
		return u, err
	}
	getSlot := func(key, signer string) (*slot, error) {
		k := [2]string{key, signer}
		if sl, ok := slots[k]; ok {
			return sl, nil
		}
		sl := &slot{}
		var seq uint64
		var h, d, kind string
		var tomb int
		err := s.db.QueryRow(`SELECT v.digest, v.seq, v.hlc, v.kind, v.tomb, COALESCE(b.size,0)
			FROM versions v LEFT JOIN blobs b ON b.digest=v.digest WHERE v.key=? AND v.signer=?`, key, signer).Scan(&d, &seq, &h, &kind, &tomb, &sl.size)
		switch {
		case err == nil:
			sl.exists = true
			sl.digest = d
			sl.tomb = tomb == 1
			sl.capped = sl.tomb && kind != object.KindEndorsement
			if sl.rank, err = rowRank(seq, h, d); err != nil {
				return nil, err
			}
		case !errors.Is(err, sql.ErrNoRows):
			return nil, err
		}
		slots[k] = sl
		return sl, nil
	}
	puts := make(map[string]int, len(parsed))
	for i, v := range parsed {
		digest := v.Digest.String()
		puts[digest] = i
		sl, err := getSlot(v.Key(), v.Signer)
		if err != nil {
			return err
		}
		if sl.exists && !v.Rank().Beats(sl.rank) {
			continue
		}
		if skip, err := prunedSkip(s.db, s.opts.Self, v); err != nil {
			return err
		} else if skip {
			continue
		}
		u, err := getUsage(v.Signer)
		if err != nil {
			return err
		}
		size := int64(len(v.PayloadBytes))
		net := size
		if sl.exists {
			net -= sl.size
		}
		security := m.Versions[i].Reserve || v.IsSecurity(s.opts.Self)
		leave := v.Object.Kind == object.KindLeave
		isTomb := v.Deleted
		capTomb := isTomb && v.Object.Kind != object.KindEndorsement

		if capTomb && !sl.capped && v.Signer != s.opts.Self && u.tomb+1 > lim.SignerTombstones {
			return &LimitError{What: "signer tombstones", Signer: v.Signer}
		}
		if !leave && !isTomb && (!sl.exists || sl.tomb) && u.live+1 > lim.SignerVersions {
			return &LimitError{What: "signer versions", Signer: v.Signer}
		}
		if net > 0 && !leave {
			maxBytes := lim.SignerBytes
			if v.Signer == s.opts.Self && !isTomb && (!sl.exists || sl.tomb) {
				// New identities of this node are refused before its deletes.
				maxBytes -= object.MaxPayload
			}
			if u.bytes+net > maxBytes {
				return &LimitError{What: "signer bytes", Signer: v.Signer}
			}
		}
		// Net signer usage and net physical storage can differ when a
		// durable reference keeps the previous digest, as with Leaves.
		blob, err := getBlob(digest)
		if err != nil {
			return err
		}
		var diskNet int64
		if blob.refs+blob.retains == 0 {
			diskNet = size
			blob.retains = addRetains[digest]
		}
		blob.refs++
		if sl.exists {
			old, err := getBlob(sl.digest)
			if err != nil {
				return err
			}
			old.refs--
			if old.refs+old.retains == 0 {
				diskNet -= sl.size
			}
		}
		maxTotal := lim.StoreBytes - lim.ReserveBytes
		if security {
			maxTotal = lim.StoreBytes
		}
		if diskNet > 0 && total+diskNet > maxTotal {
			return &LimitError{What: "store bytes"}
		}

		// Account the version for the following ones of this mutation.
		total += diskNet
		if !leave {
			u.bytes += net
			switch {
			case !isTomb && (!sl.exists || sl.tomb):
				u.live++
			case isTomb && sl.exists && !sl.tomb:
				u.live--
			}
		}
		if capTomb && !sl.capped {
			u.tomb++
		} else if !capTomb && sl.capped {
			u.tomb--
		}
		sl.exists, sl.rank, sl.size, sl.tomb, sl.capped = true, v.Rank(), size, isTomb, capTomb
		sl.digest = digest
	}
	for d := range addRetains {
		i, ok := puts[d]
		if !ok {
			continue // preparation already checked this existing blob
		}
		b, err := getBlob(d)
		if err != nil {
			return err
		}
		if b.refs+b.retains != 0 {
			continue
		}
		v := parsed[i] // for example, the losing version of an equivocation
		total += int64(len(v.PayloadBytes))
		maxTotal := lim.StoreBytes - lim.ReserveBytes
		if m.Versions[i].Reserve || v.IsSecurity(s.opts.Self) {
			maxTotal = lim.StoreBytes
		}
		if total > maxTotal {
			return &LimitError{What: "store bytes"}
		}
	}
	return nil
}

// ---- parking ----

// ParkedRow is a version held aside until it can be judged.
type ParkedRow struct {
	Digest   string
	Signer   string
	Key      string
	Reason   string // e.g. "no-claim", "clock-ahead"
	Envelope object.Envelope
	Size     int
	At       int64
	Known    bool // the signer is a known key
}

// Park holds an envelope aside (never journaled: parked versions are not
// decided). Quotas apply before parking: 100 per signer, 2000 rows,
// 16 MiB, and 100 rows for all unknown signers together. A digest already
// parked is a no-op.
func (s *Store) Park(env object.Envelope, reason string, known bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	v, err := object.ParseVersion(env)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrBadMutation, err)
	}
	if err := v.Verify(); err != nil {
		return fmt.Errorf("%w: %v", ErrBadMutation, err)
	}
	d := v.Digest.String()
	var one int
	if err := s.db.QueryRow(`SELECT 1 FROM parked WHERE digest=?`, d).Scan(&one); err == nil {
		_, err := s.db.Exec(`UPDATE parked SET reason=CASE WHEN reason LIKE 'request-incarnation:%' THEN reason ELSE ? END, known=MAX(known,?) WHERE digest=?`, reason, known, d)
		return err
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err := s.checkLimits(&Mutation{Versions: []Put{{Envelope: env}}}, []*object.Version{v}); err != nil {
		return err
	}
	lim := s.opts.Limits
	var rows int
	var bytes int64
	if err := s.db.QueryRow(`SELECT count(*), COALESCE(SUM(size),0) FROM parked`).Scan(&rows, &bytes); err != nil {
		return err
	}
	if rows+1 > lim.ParkedRows {
		return &LimitError{Parking: true, What: "parked rows"}
	}
	if bytes+int64(len(v.PayloadBytes)) > lim.ParkedBytes {
		return &LimitError{Parking: true, What: "parked bytes"}
	}
	var perSigner int
	if err := s.db.QueryRow(`SELECT count(*) FROM parked WHERE signer=?`, v.Signer).Scan(&perSigner); err != nil {
		return err
	}
	if perSigner+1 > lim.ParkedPerSigner {
		return &LimitError{Parking: true, What: "parked per signer", Signer: v.Signer}
	}
	if !known {
		var unk int
		if err := s.db.QueryRow(`SELECT count(*) FROM parked WHERE known=0`).Scan(&unk); err != nil {
			return err
		}
		if unk+1 > lim.ParkedUnknownAll {
			return &LimitError{Parking: true, What: "parked unknown signers"}
		}
	}
	k := 0
	if known {
		k = 1
	}
	_, err = s.db.Exec(`INSERT INTO parked(digest,signer,key,reason,payload,sig,opsig,size,at,known) VALUES(?,?,?,?,?,?,?,?,?,?)`,
		d, v.Signer, v.Key(), reason, v.PayloadBytes, v.Sig, nilIfEmpty(v.OpSig), len(v.PayloadBytes), s.opts.Now().UnixNano(), k)
	return err
}

// Unpark removes a parked row, returning it.
func (s *Store) Unpark(digest string) (*ParkedRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return nil, err
	}
	rows, err := s.parkedWhere(`digest=?`, digest)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	if _, err := s.db.Exec(`DELETE FROM parked WHERE digest=?`, digest); err != nil {
		return nil, err
	}
	return rows[0], nil
}

// Parked lists parked rows, oldest first.
func (s *Store) Parked() ([]*ParkedRow, error) { return s.parkedWhere(`1=1`) }

func (s *Store) parkedWhere(where string, args ...any) ([]*ParkedRow, error) {
	rs, err := s.db.Query(`SELECT digest,signer,key,reason,payload,sig,opsig,size,at,known FROM parked WHERE `+where+` ORDER BY at, digest`, args...)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []*ParkedRow
	for rs.Next() {
		var r ParkedRow
		var payload, sig, opsig []byte
		var known int
		if err := rs.Scan(&r.Digest, &r.Signer, &r.Key, &r.Reason, &payload, &sig, &opsig, &r.Size, &r.At, &known); err != nil {
			return nil, err
		}
		r.Known = known == 1
		r.Envelope = envelopeOf(payload, sig, opsig)
		out = append(out, &r)
	}
	return out, rs.Err()
}

func envelopeOf(payload, sig, opsig []byte) object.Envelope {
	e := object.Envelope{Payload: rawB64(payload), Sig: rawB64(sig)}
	if len(opsig) > 0 {
		o := rawB64(opsig)
		e.OpSig = &o
	}
	return e
}
