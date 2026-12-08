package receive

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

const (
	departureKey       = "departure-inventory"
	departureAckKey    = "departure-ack"
	leaveBlockedPrefix = "leave-blocked:"
)

var ErrInventory = errors.New("receive: invalid or incomplete Leave inventory")

// LeaveExchange is the exact signed Leave and every version it lists.
type LeaveExchange struct {
	Leave     object.Envelope   `json:"leave"`
	Inventory []object.Envelope `json:"inventory"`
}

type departurePlan struct {
	Inventory []string `json:"inventory"`
	HLC       hlc.Time `json:"hlc"`
}

func inventoryKind(kind string) bool {
	switch kind {
	case object.KindEndorsement, object.KindDistribution, object.KindRollout, object.KindSecret, object.KindServiceName:
		return true
	}
	return false
}

func leaveKey(key string) string {
	return (object.Identity{Kind: object.KindLeave, Scope: key, Name: "node"}).Key()
}

func (e *Engine) receiveLeave(v *object.Version, local bool) (Outcome, error) {
	digest := v.Digest.String()
	old, err := e.db.Version(v.Key(), v.Signer)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return Refused, e.failed(err)
	}
	if old != nil {
		if old.Digest == digest {
			return Stale, nil
		}
		if _, err := e.db.Equivocation(v.Signer); err == nil {
			return Stale, nil
		} else if !errors.Is(err, store.ErrNotFound) {
			return Refused, e.failed(err)
		}
	}
	var evict []store.Removal
	if e.known[v.Signer] == "" && v.Signer != e.Self() {
		var room bool
		var err error
		evict, room, err = e.leaveRoom(v)
		if err != nil {
			return Refused, err
		}
		if !room {
			return Refused, e.noteUnknownDrop()
		}
	}
	blocked := e.blockedLeaves[v.Signer]
	m := &store.Mutation{Retain: []string{digest}}
	if blocked != "" && (blocked == digest || old != nil) {
		m.Meta = map[string]string{
			leaveBlockedPrefix + v.Signer: "",
			exportEpochKey:                strconv.FormatUint(e.exportEpoch+1, 10),
		}
	}
	if old == nil {
		body, err := v.LeaveBody()
		if err != nil {
			return Refused, err
		}
		for _, d := range body.Inventory {
			m.Leaves = append(m.Leaves, store.LeaveRow{Signer: v.Signer, Digest: d})
		}
	} else {
		m.Equivocations = []store.Equivocation{{Signer: v.Signer, A: old.Digest, B: digest}}
	}
	withEviction(m, evict)
	regressed := v.Signer == e.Self() && !local
	if regressed {
		if m.Meta == nil {
			m.Meta = map[string]string{}
		}
		m.Meta[regressedKey] = strconv.FormatUint(e.regressed+1, 10)
		m.Meta[departureKey] = ""
	}
	// An ahead Leave is effective immediately without contributing its HLC.
	_, merge := object.ClockCheck(v, e.now())
	if err := e.commit(v, m, !local && merge); err != nil {
		if errors.Is(err, store.ErrLimit) {
			if e.known[v.Signer] == "" && !e.view.Reachable(v.Signer) && v.Signer != e.Self() {
				return Refused, e.noteUnknownDrop()
			}
			if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{leaveBlockedPrefix + v.Signer: digest}}); err != nil {
				return Refused, e.failed(err)
			}
			if err := e.refresh(); err != nil {
				return Refused, err
			}
			return Refused, ErrSuspended
		}
		return Refused, err
	}
	if len(evict) > 0 {
		e.unknownRefill = refillPending
	}
	if regressed {
		e.departure = ""
		e.regressed++
	}
	return Stored, nil
}

// PrepareLeave freezes publishing and journals the inventory before signing
// the Leave. After a restart it returns the same signed bytes. A recovered
// peer copy of an unexpected own Leave requires an explicit local wipe.
func (e *Engine) PrepareLeave() (LeaveExchange, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out LeaveExchange
	if e.fault != nil {
		return out, e.fault
	}
	if e.departure == "" {
		if e.view.Left(e.Self()) {
			return out, ErrLeft
		}
		if e.mesh == "" {
			return out, ErrNotMember
		}
		rows, err := e.db.BySigner(e.Self())
		if err != nil {
			return out, e.failed(err)
		}
		var digests []string
		for _, row := range rows {
			if !inventoryKind(row.Kind) {
				continue
			}
			if row.Kind == object.KindSecret {
				// A Secret a Program made for this node alone lapses with it.
				v, err := e.db.Blob(row.Digest)
				if err != nil {
					return out, e.failed(err)
				}
				if _, local := localSecretProgram(v); local {
					continue
				}
			}
			digests = append(digests, row.Digest)
		}
		if len(digests) > object.MaxLeaveInventory {
			return out, ErrInventory
		}
		if digests == nil {
			digests = []string{}
		}
		stamp := e.clock.Now()
		raw, _ := json.Marshal(departurePlan{Inventory: digests, HLC: stamp})
		if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{departureKey: string(raw)}, HLCFloor: &stamp}); err != nil {
			return out, e.failed(err)
		}
		e.departure = string(raw)
		e.signal()
	}
	var plan departurePlan
	if err := json.Unmarshal([]byte(e.departure), &plan); err != nil {
		return out, e.failed(err)
	}
	for _, d := range plan.Inventory {
		v, err := e.db.Blob(d)
		if err != nil {
			return out, e.failed(err)
		}
		out.Inventory = append(out.Inventory, v.Envelope)
	}
	row, err := e.db.Version(leaveKey(e.Self()), e.Self())
	if err == nil {
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return out, e.failed(err)
		}
		out.Leave = v.Envelope
		return out, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return out, e.failed(err)
	}
	v, err := e.sign(manifest(object.KindLeave, e.Self(), "node", object.LeaveBody{Inventory: plan.Inventory}), false, 1, plan.HLC, e.mesh)
	if err != nil {
		return out, err
	}
	if _, err := e.receiveLeave(v, true); err != nil {
		return out, err
	}
	out.Leave = v.Envelope
	return out, nil
}

// CheckLeavePeer authorizes the TLS key before the transport reads a Leave
// upload and reports whether the receiver could store its inventory.
func (e *Engine) CheckLeavePeer(peer string) (inventory bool, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.checkLeavePeer(peer); err != nil {
		return false, err
	}
	if e.view.Active(peer) {
		return true, nil
	}
	if _, err := e.db.Version(leaveKey(peer), peer); err == nil {
		return e.view.Reachable(peer), nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return false, e.failed(err)
	}
	if e.blockedLeaves[peer] != "" && e.reachableWithoutLeaveBlock(peer) {
		return true, nil
	}
	return false, ErrNotMember
}

func (e *Engine) checkLeavePeer(peer string) error {
	if e.fault != nil {
		return e.fault
	}
	if e.mesh == "" || e.departure != "" || !e.view.Active(e.Self()) ||
		(!e.view.Active(peer) && (e.known[peer] == "" || !e.view.Left(peer))) {
		return ErrNotMember
	}
	return nil
}

// AcceptLeave receives a bounded exchange from the authenticated leaving key.
// A reachable leaver also has its listed inventory stored before receipt.
func (e *Engine) AcceptLeave(peer string, exchange LeaveExchange) (string, error) {
	v, err := verified(exchange.Leave)
	if err != nil || v.Object.Kind != object.KindLeave || v.Signer != peer || peer == e.Self() {
		return "", ErrInventory
	}
	// Check membership before verifying the inventory. Check again under
	// the lock used for acceptance so revocation cannot race the upload.
	e.mu.Lock()
	err = e.authorizeLeaveUpload(v)
	receiptOnly := err == nil && !e.view.Reachable(peer) && e.blockedLeaves[peer] == ""
	if receiptOnly {
		err = e.checkLeaveReceipt(peer)
	}
	e.mu.Unlock()
	if err != nil {
		return "", err
	}
	if receiptOnly {
		return v.Digest.String(), nil
	}
	body, err := v.LeaveBody()
	if err != nil || len(body.Inventory) != len(exchange.Inventory) {
		return "", ErrInventory
	}
	digests := map[string]bool{}
	for _, d := range body.Inventory {
		digests[d] = true
	}
	identities := map[string]bool{}
	inventory := make([]*object.Version, 0, len(body.Inventory))
	var bytes int64
	for _, env := range exchange.Inventory {
		item, err := verified(env)
		if err != nil || item.Signer != peer || item.Mesh != v.Mesh || !inventoryKind(item.Object.Kind) ||
			!digests[item.Digest.String()] || identities[item.Key()] {
			return "", ErrInventory
		}
		delete(digests, item.Digest.String())
		identities[item.Key()] = true
		inventory = append(inventory, item)
		bytes += int64(len(item.PayloadBytes))
	}
	if bytes > store.DefaultLimits().SignerBytes {
		return "", ErrInventory
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.authorizeLeaveUpload(v); err != nil {
		return "", err
	}
	outcome, err := e.receiveLeave(v, false)
	if err != nil {
		return "", err
	}
	if outcome == Refused {
		return "", ErrInventory
	}
	if err := e.checkLeaveReceipt(peer); err != nil {
		return "", err
	}

	if !e.view.Reachable(peer) {
		return v.Digest.String(), nil
	}

	// The Leave is already effective. In at most two more journal entries,
	// remove any unlisted versions and store the missing listed versions.
	m := &store.Mutation{}
	var removals []store.Removal
	floor := e.clock.Last()
	reserve := e.grantedAll(peer)
	now := e.now()
	for _, item := range inventory {
		current, err := e.db.Version(item.Key(), peer)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return "", e.failed(err)
		}
		if current != nil && current.Digest == item.Digest.String() {
			continue
		}
		park, merge := object.ClockCheck(item, now)
		if park || item.Key() == e.genesis.Key() || (current != nil && e.view.Listed(peer, current.Digest)) {
			return "", fmt.Errorf("%w: %s", ErrInventory, item.Digest)
		}
		if merge && floor.Before(item.HLC) {
			floor = item.HLC
		}
		if current != nil {
			removals = append(removals, store.Removal{Key: item.Key(), Signer: peer})
		}
		m.Versions = append(m.Versions, store.Put{Envelope: item.Envelope, Reserve: reserve})
	}
	if len(removals) > 0 {
		if err := e.removeUnlisted(removals); err != nil {
			return "", err
		}
	}
	if len(m.Versions) > 0 {
		if floor != e.db.HLCFloor() {
			m.HLCFloor = &floor
		}
		if _, err := e.dbCommit(m); err != nil {
			return "", e.failed(err)
		}
		e.clock.Floor(floor)
		if err := e.refresh(); err != nil {
			return "", err
		}
		e.signal()
	}
	return v.Digest.String(), nil
}

func (e *Engine) checkLeaveReceipt(peer string) error {
	if e.blockedLeaves[peer] != "" {
		return ErrInventory
	}
	if _, err := e.db.Equivocation(peer); err == nil {
		return ErrInventory
	} else if !errors.Is(err, store.ErrNotFound) {
		return e.failed(err)
	}
	return nil
}

// The Leave already invalidates these rows. Journal removals together,
// before writing their exact listed replacements. A retry can finish an
// interrupted upload without making an unlisted row effective again.
func (e *Engine) removeUnlisted(rows []store.Removal) error {
	if _, err := e.dbCommit(&store.Mutation{Removals: rows}); err != nil {
		return e.failed(err)
	}
	e.signal()
	return nil
}

func (e *Engine) authorizeLeaveUpload(v *object.Version) error {
	peer := v.Signer
	if err := e.checkLeavePeer(peer); err != nil {
		return err
	}
	if v.Mesh != e.mesh {
		return ErrNotMember
	}
	if e.view.Active(peer) {
		return nil
	}
	stored, err := e.db.Version(v.Key(), peer)
	switch {
	case err == nil:
		if stored.Digest == v.Digest.String() {
			return nil
		}
	case !errors.Is(err, store.ErrNotFound):
		return e.failed(err)
	case e.blockedLeaves[peer] == v.Digest.String():
		if e.reachableWithoutLeaveBlock(peer) {
			return nil
		}
	}
	return ErrNotMember
}

// A quota-blocked first Leave can be retried while the underlying
// membership path still reaches its signer.
func (e *Engine) reachableWithoutLeaveBlock(peer string) bool {
	departures := make(map[string]member.Departure, len(e.departures)-1)
	for key, departure := range e.departures {
		if key != peer {
			departures[key] = departure
		}
	}
	return member.Build(e.genesis, e.claims, departures).Reachable(peer)
}

// AcknowledgeLeave journals a matching receipt. The host can then wipe the
// departed node's state and installed programs.
func (e *Engine) AcknowledgeLeave(digest string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	row, err := e.db.Version(leaveKey(e.Self()), e.Self())
	if err != nil {
		return err
	}
	if e.departure == "" || row.Digest != digest {
		return ErrInventory
	}
	if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{departureAckKey: digest}}); err != nil {
		return e.failed(err)
	}
	return nil
}

// LeaveAcknowledged reports a durable receipt across restart.
func (e *Engine) LeaveAcknowledged() (bool, error) {
	digest, _, err := e.db.Meta(departureAckKey)
	return digest != "", err
}
