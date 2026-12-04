package receive

import (
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

func (e *Engine) requestResync() error {
	elapsed := e.elapsed()
	if !e.throttled || elapsed-e.lastResync >= 10*time.Minute {
		if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{resyncKey: strconv.FormatUint(e.resync+1, 10)}}); err != nil {
			return e.failed(err)
		}
		e.throttled = true
		e.lastResync = elapsed
		e.resync++
		e.signal()
	}
	return nil
}

func (e *Engine) noteUnknownDrop() error {
	if e.unknownRefill == refillPending {
		return nil
	}
	if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{unknownRefillKey: refillPending}}); err != nil {
		return e.failed(err)
	}
	e.unknownRefill = refillPending
	return nil
}

// CompleteRefill retires an evidence-drop marker after a peer checkpoints a
// full scan for its generation. Other peers still have their own cursors.
func (e *Engine) CompleteRefill(generation uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.unknownRefill == "" || e.unknownRefill == refillPending {
		return nil
	}
	requested, err := strconv.ParseUint(e.unknownRefill, 10, 64)
	if err != nil {
		return e.failed(err)
	}
	if generation < requested {
		return nil
	}
	if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{unknownRefillKey: ""}}); err != nil {
		return e.failed(err)
	}
	e.unknownRefill = ""
	return nil
}

// Sweep retries parked versions, witnesses expiries and runs retention. The
// host calls it on a timer. Open also runs it before serving.
func (e *Engine) Sweep() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return e.fault
	}
	wasAhead := e.ahead
	if e.clockAhead() != wasAhead {
		e.signal()
		e.markRequests()
	}
	now, elapsed := e.now(), e.elapsed()
	e.requestScanDue(now)
	if wall := time.Duration(now.UnixNano() - e.lastWall.UnixNano()); wall-(elapsed-e.lastMono) > time.Minute {
		if err := e.requestResync(); err != nil {
			return err
		}
	}
	e.lastWall, e.lastMono = now, elapsed
	if e.mesh == "" {
		return nil
	}
	if err := e.refresh(); err != nil {
		return err
	}
	if err := e.checkGuards(); err != nil {
		return err
	}
	for {
		rows, err := e.db.Parked()
		if err != nil {
			return e.failed(err)
		}
		progress := false
		for _, row := range rows {
			if e.known[row.Signer] == "" && now.Sub(time.Unix(0, row.At)) >= evictionWait {
				// Parked payloads are not journaled. Record the drop
				// before deleting so a crash can only leave extra data.
				if err := e.noteUnknownDrop(); err != nil {
					return err
				}
				if _, err := e.db.Unpark(row.Digest); err != nil {
					return e.failed(err)
				}
				continue
			}
			v, err := verified(row.Envelope)
			if err != nil {
				return e.failed(err)
			}
			outcome, err := e.receive(v)
			if errors.Is(err, store.ErrLimit) || errors.Is(err, ErrSuspended) {
				continue
			}
			if err != nil {
				return err
			}
			if outcome == Parked {
				continue
			}
			if outcome == Refused && e.known[row.Signer] == "" {
				if err := e.noteUnknownDrop(); err != nil {
					return err
				}
			}
			if _, err := e.db.Unpark(row.Digest); err != nil {
				return e.failed(err)
			}
			progress = progress || outcome == Stored
		}
		if !progress {
			break
		}
	}
	if err := e.retireRequests(now); err != nil {
		return err
	}
	e.refusalsChanged = true
	if err := e.afterReceive(); err != nil {
		return err
	}
	if err := e.cleanStatus(now); err != nil {
		return err
	}
	return e.evict(now)
}

func (e *Engine) cleanStatus(now time.Time) error {
	rows, err := e.db.ByKind(object.KindStatus)
	if err != nil {
		return e.failed(err)
	}
	var removals []store.Removal
	for _, row := range rows {
		age := now.Sub(time.Unix(0, row.HLC.Wall))
		// Only a Status the last sweep kept is refreshed: one no owner
		// wants is the sweep's to retire, and, left alone, it ages out.
		if age >= statusRefresh && !row.Tomb && row.Signer == e.Self() && e.canSign() == nil && e.keepStatus(row.Key) {
			v, err := e.db.Blob(row.Digest)
			if err != nil {
				return e.failed(err)
			}
			if _, err := e.publish(v.Object, false); err == nil {
				continue
			} else if !errors.Is(err, store.ErrLimit) {
				return err
			}
		}
		if age >= statusDrop {
			removals = append(removals, store.Removal{Key: row.Key, Signer: row.Signer})
		}
	}
	if len(removals) == 0 {
		return nil
	}
	if err := e.db.CommitStatus(nil, removals); err != nil {
		return e.failed(err)
	}
	e.signal()
	return nil
}

// keepStatus reports whether the last SweepStatus kept the Status of key;
// before any sweep, every Status is kept.
func (e *Engine) keepStatus(key string) bool {
	if e.statusKeep == nil {
		return true
	}
	id, err := object.ParseKey(key)
	return err == nil && e.statusKeep[id.Name]
}

func (e *Engine) evict(now time.Time) error {
	signers, err := e.db.EvictableSigners()
	if err != nil {
		return e.failed(err)
	}
	m := &store.Mutation{Meta: map[string]string{}}
	elapsed := e.elapsed()
	for _, signer := range signers {
		if signer == e.Self() || e.view.Reachable(signer) {
			continue
		}
		key := unreachablePrefix + signer
		text, _, err := e.db.Meta(key)
		if err != nil {
			return e.failed(err)
		}
		if text == "" || text == "0" {
			m.Meta[key] = sincePrefix + strconv.FormatInt(now.UnixNano(), 10)
			e.evictAt[signer] = elapsed + evictionWait
			continue
		}
		stamp := strings.TrimPrefix(strings.TrimPrefix(text, sincePrefix), evictedPrefix)
		deadline, ok := e.evictAt[signer]
		if !ok {
			at, err := strconv.ParseInt(stamp, 10, 64)
			if err != nil {
				return e.failed(err)
			}
			age := max(0, now.Sub(time.Unix(0, at)))
			deadline = elapsed + max(0, evictionWait-age)
			e.evictAt[signer] = deadline
		}
		if elapsed < deadline {
			continue
		}
		before := len(m.Removals)
		if err := e.evictSigner(signer, m); err != nil {
			return err
		}
		if len(m.Removals) == before {
			continue
		}
		if e.known[signer] == "" {
			m.Meta[key] = ""
			m.Meta[unknownRefillKey] = refillPending
			delete(e.evictAt, signer)
		} else if !strings.HasPrefix(text, evictedPrefix) {
			m.Meta[key] = evictedPrefix + stamp
		}
	}
	rows, err := e.db.BySigner(e.Self())
	if err != nil {
		return e.failed(err)
	}
	for _, row := range rows {
		if !object.NodeScoped(row.Kind) || !row.Tomb || row.HLC.Wall >= now.Add(-statusDrop).UnixNano() {
			continue
		}
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return e.failed(err)
		}
		if v.Role() != object.RoleCommitted {
			continue
		}
		md := v.Object.Metadata
		m.Removals = append(m.Removals, store.Removal{Key: row.Key, Signer: row.Signer,
			Pruned: &store.Pruned{UID: md.UID, Created: md.Created.String(), Digest: row.Digest, Seq: row.Seq}})
	}
	if len(m.Meta) == 0 && len(m.Removals) == 0 {
		return nil
	}
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	if m.Meta[unknownRefillKey] == refillPending {
		e.unknownRefill = refillPending
	}
	if err := e.refresh(); err != nil {
		return err
	}
	e.signal()
	return nil
}

func (e *Engine) evictSigner(signer string, m *store.Mutation) error {
	rows, err := e.db.BySigner(signer)
	if err != nil {
		return e.failed(err)
	}
	known := e.known[signer] != ""
	for _, row := range rows {
		if row.Kind == object.KindLeave || row.Digest == e.genesis.Digest.String() ||
			(row.Tomb && row.Kind != object.KindStatus) {
			continue
		}
		refs, err := e.db.BlobRefs(row.Digest)
		if err != nil {
			return e.failed(err)
		}
		if refs > 1 {
			// A referenced version is pinned by another durable decision,
			// for example a committed warren/request annotation.
			continue
		}
		id, err := object.ParseKey(row.Key)
		if err != nil {
			return e.failed(err)
		}
		if id.Scope == e.Self() && object.NodeScoped(id.Kind) {
			result, err := e.db.Request(row.Digest)
			if errors.Is(err, store.ErrNotFound) || (result != nil && !store.FinalOutcome(result.Outcome)) {
				// Until it has a final decision, keep the revoked
				// request behind the membership revision fence.
				continue
			}
			if err != nil {
				return e.failed(err)
			}
		}
		m.Removals = append(m.Removals, store.Removal{Key: row.Key, Signer: row.Signer})
		if known && (inventoryKind(row.Kind) || row.Kind == object.KindNodePolicy || row.Kind == object.KindNode) {
			m.Evicted = append(m.Evicted, store.Evicted{Key: row.Key, Signer: row.Signer,
				Digest: row.Digest, Seq: row.Seq, HLC: row.HLC.String()})
		}
	}
	return nil
}

// leaveRoom makes room under the separate cap on Leaves of never-known
// signers. When full it picks the oldest such Leaves (first in, first out)
// for removal. The caller commits the removals, and the drop marker from
// evictionMeta, in the same mutation as the incoming Leave, so a quota
// refusal of the new Leave evicts nothing. Leaves of known signers are
// never evicted.
//
// Eviction is not lossless at the moment its signer first becomes
// reachable: until the refill the pending flag requests has restored the
// Leave, the leaver can look Active. The refill repairs it.
func (e *Engine) leaveRoom(v *object.Version) ([]store.Removal, bool, error) {
	limits := e.db.Limits()
	size := int64(len(v.PayloadBytes))
	count, bytes := e.unknownLeaves.count, e.unknownLeaves.bytes
	fits := func() bool { return count < limits.UnknownLeaveProofs && bytes+size <= limits.UnknownLeaveBytes }
	if fits() {
		return nil, true, nil
	}
	if size > limits.UnknownLeaveBytes {
		return nil, false, nil
	}
	proofs, err := e.db.LeaveProofs()
	if err != nil {
		return nil, false, e.failed(err)
	}
	usage := make(map[string]store.LeaveProofRow, len(proofs))
	for _, p := range proofs {
		usage[p.Signer] = p
	}
	rows, err := e.db.ByKind(object.KindLeave)
	if err != nil {
		return nil, false, e.failed(err)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Rev < rows[j].Rev })
	var removals []store.Removal
	for _, row := range rows {
		if fits() {
			break
		}
		if e.known[row.Signer] != "" || row.Signer == v.Signer || row.Signer == e.Self() {
			continue
		}
		removals = append(removals, store.Removal{Key: row.Key, Signer: row.Signer, Forget: true})
		count -= usage[row.Signer].Count
		bytes -= usage[row.Signer].Bytes
	}
	if !fits() {
		return nil, false, nil
	}
	return removals, true, nil
}

// tombstoneRoom is leaveRoom for endorsement tombstones of never-known
// signers. It leaves no watermark: a signer that becomes reachable later
// has its revocations refilled, and until then the same caveat applies.
func (e *Engine) tombstoneRoom(v *object.Version) ([]store.Removal, bool, error) {
	limits := e.db.Limits()
	size := int64(len(v.PayloadBytes))
	count, bytes := e.unknownTombs.count, e.unknownTombs.bytes
	fits := func() bool { return count < limits.UnknownTombstones && bytes+size <= limits.UnknownTombstoneBytes }
	if fits() {
		return nil, true, nil
	}
	if size > limits.UnknownTombstoneBytes {
		return nil, false, nil
	}
	endorsements, err := e.db.Endorsements()
	if err != nil {
		return nil, false, e.failed(err)
	}
	sizes := make(map[string]int64, len(endorsements))
	for _, row := range endorsements {
		sizes[row.Digest] = row.Size
	}
	rows, err := e.db.ByKind(object.KindEndorsement)
	if err != nil {
		return nil, false, e.failed(err)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Rev < rows[j].Rev })
	var removals []store.Removal
	for _, row := range rows {
		if fits() {
			break
		}
		if !row.Tomb || e.known[row.Signer] != "" || row.Signer == e.Self() {
			continue
		}
		refs, err := e.db.BlobRefs(row.Digest)
		if err != nil {
			return nil, false, e.failed(err)
		}
		if refs > 1 {
			continue
		}
		removals = append(removals, store.Removal{Key: row.Key, Signer: row.Signer})
		count--
		bytes -= sizes[row.Digest]
	}
	if !fits() {
		return nil, false, nil
	}
	return removals, true, nil
}

// withEviction adds evictions and their refill marker to m.
func withEviction(m *store.Mutation, removals []store.Removal) {
	if len(removals) == 0 {
		return
	}
	m.Removals = append(m.Removals, removals...)
	if m.Meta == nil {
		m.Meta = map[string]string{}
	}
	m.Meta[unknownRefillKey] = refillPending
}
