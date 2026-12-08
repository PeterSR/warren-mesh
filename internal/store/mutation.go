package store

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Mutation is one transition of the node's state: the unit of the journal
// and of Store.Commit. Everything in it is applied in one SQLite
// transaction, after the journal entry is durable. Applying is deterministic
// given the database it starts from, which is what makes replay safe.
//
// Callers fill the content; the store fills Gen and At.
type Mutation struct {
	// Gen and At are set by Commit: the generation number (when Changes is
	// not empty) and the wall time in unix nanoseconds.
	Gen uint64 `json:"gen,omitempty"`
	At  int64  `json:"at,omitempty"`

	// Generation metadata, used when Changes is not empty.
	Principal string `json:"principal,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Attempt   string `json:"attempt,omitempty"`

	// Versions are signed versions to store as their signer's version of the
	// identity when they win the order (this node's own versions, requests,
	// facts, wishes).
	Versions []Put `json:"versions,omitempty"`
	// Changes are the committed changes of one generation, with exact
	// before and after digests (tombstones included).
	Changes []Change `json:"changes,omitempty"`
	// Outcomes are request outcomes decided in this generation (`committed`
	// only: other outcomes are plain rows, see SetOutcome).
	Outcomes []Outcome `json:"outcomes,omitempty"`
	// DeleteAppliedBy removes local Distribution application records for
	// the named creator in the same transaction as delete-by.
	DeleteAppliedBy string `json:"deleteAppliedBy,omitempty"`
	// Removals delete a signer's stored version of an identity, optionally
	// leaving a prune marker (own tombstone pruning, unreachable signers).
	Removals []Removal `json:"removals,omitempty"`
	// Evicted records the highest-seen (seq, hlc, digest) of identities
	// whose payloads were removed, kept for authorization.
	Evicted []Evicted `json:"evicted,omitempty"`
	// Retain and Release adjust the reference count of blobs held for
	// reasons other than being a stored version (a request named by a
	// committed warren/request annotation, a listed Leave version).
	Retain  []string `json:"retain,omitempty"`
	Release []string `json:"release,omitempty"`

	Leaves        []LeaveRow     `json:"leaves,omitempty"`
	Equivocations []Equivocation `json:"equivocations,omitempty"`
	Expiries      []Expiry       `json:"expiries,omitempty"`

	// Meta sets free-form meta keys (mesh id, genesis digest). An empty
	// value removes a key. The store's own keys are refused.
	Meta map[string]string `json:"meta,omitempty"`

	// SeqBlock raises the reserved seq bound (the node-wide counter hands out
	// seqs up to it without asking again).
	SeqBlock uint64 `json:"seqBlock,omitempty"`
	// HLCFloor sets the HLC floor. It is a set, not a max, because
	// `warren node clock reset` journals a floor equal to wall time.
	HLCFloor *hlc.Time `json:"hlcFloor,omitempty"`
}

// Put is one version to store.
type Put struct {
	Envelope object.Envelope `json:"envelope"`
	// Reserve marks the version as security content that may use the
	// store's reserve even when the store derives otherwise.
	Reserve bool `json:"reserve,omitempty"`
}

// Change is one object's step in a generation.
type Change struct {
	Key    string `json:"key"`
	Before string `json:"before"` // digest of the committed version, or "" for none
	After  string `json:"after"`  // digest of the new committed version (a tombstone included)
	// OwnersBefore and OwnersAfter are the ownership records (JSON text) when
	// ownership changes.
	OwnersBefore string `json:"ownersBefore,omitempty"`
	OwnersAfter  string `json:"ownersAfter,omitempty"`
}

// Request outcomes.
const (
	OutcomeCommitted        = "committed"
	OutcomeStaleBase        = "stale-base"
	OutcomeNotAccepted      = "not-accepted"
	OutcomeUnknownField     = "unknown-field"
	OutcomeUIDMismatch      = "uid-mismatch"
	OutcomeExpired          = "expired"
	OutcomeGuardUnavailable = "guard-unavailable"
	OutcomeSuperseded       = "superseded"
	OutcomeHeld             = "held"
	OutcomeWaitingForSigner = "waiting-for-signer"
)

// FinalOutcome reports whether o is final: a new attempt needs a new signed
// request. `held` and `waiting-for-signer` are retried.
func FinalOutcome(o string) bool {
	switch o {
	case OutcomeCommitted, OutcomeStaleBase, OutcomeNotAccepted, OutcomeUnknownField,
		OutcomeUIDMismatch, OutcomeExpired, OutcomeGuardUnavailable, OutcomeSuperseded:
		return true
	}
	return false
}

// ValidOutcome reports whether o is a known outcome.
func ValidOutcome(o string) bool {
	return FinalOutcome(o) || o == OutcomeHeld || o == OutcomeWaitingForSigner
}

// Outcome is the stored result of one request digest.
type Outcome struct {
	Digest string `json:"digest"`
	Key    string `json:"key"`
	Signer string `json:"signer"`
	// Outcome is one of the Outcome constants.
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
	// Gen is set by the store for committed outcomes.
	Gen    uint64 `json:"gen,omitempty"`
	At     int64  `json:"at,omitempty"`
	Issued int64  `json:"-"`
}

// Metadata keys shared with the receive engine.
const (
	// KnownMemberPrefix marks signers that were ever reachable.
	KnownMemberPrefix = "known-member:"
	// UnknownRefillKey requests a refill of dropped unknown-signer evidence.
	UnknownRefillKey = "unknown-evidence-refill"
)

// Removal drops a stored version.
type Removal struct {
	Key    string  `json:"key"`
	Signer string  `json:"signer"`
	Pruned *Pruned `json:"pruned,omitempty"`
	// Forget permits removing a Leave, with its equivocation marker. Only
	// retention of a never-known signer's proof uses it.
	Forget bool `json:"forget,omitempty"`
}

// Pruned is the marker an own pruned tombstone leaves: the
// current base for a recreate, and the point below which own-signed versions
// of the identity are discarded.
type Pruned struct {
	UID     string `json:"uid"`
	Created string `json:"created"`
	Digest  string `json:"digest"`
	Seq     uint64 `json:"seq"`
}

// Evicted is the authorization record of an evicted identity.
type Evicted struct {
	Key    string `json:"key"`
	Signer string `json:"signer"`
	Seq    uint64 `json:"seq"`
	HLC    string `json:"hlc"`
	Digest string `json:"digest"`
}

// LeaveRow lists one digest a Leave keeps valid.
type LeaveRow struct {
	Signer string `json:"signer"`
	Digest string `json:"digest"`
}

// Equivocation is the permanent marker of two distinct valid Leaves of one key.
type Equivocation struct {
	Signer string `json:"signer"`
	A      string `json:"a"`
	B      string `json:"b"`
}

// Expiry records a decided (or merely tracked) Endorsement expiry.
type Expiry struct {
	Endorsement string `json:"endorsement"`
	Decided     bool   `json:"decided"`
}

func marshalMutation(m *Mutation) ([]byte, error) { return json.Marshal(m) }

func unmarshalMutation(b []byte, m *Mutation) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	// Unknown fields are refused: an entry this binary cannot interpret
	// completely must not be applied partially. A newer binary that adds
	// fields must also raise the journal format.
	dec.DisallowUnknownFields()
	if err := dec.Decode(m); err != nil {
		return fmt.Errorf("%w: %v", ErrJournalCorrupt, err)
	}
	return nil
}

// Result describes what a Commit did.
type Result struct {
	// Entry is the journal entry number.
	Entry uint64
	// Gen is the generation number, 0 when the mutation had no changes.
	Gen uint64
	// Stored[i] reports whether Versions[i] became the stored version (false
	// when a better one was already stored or it was discarded).
	Stored []bool
}
