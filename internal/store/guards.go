package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// GuardMetaPrefix is the Mutation.Meta key prefix of lockout guard records
// records: `guard:<attempt>` set to the JSON of a Guard, or "" to remove
// it. Like applied Distribution records they travel as meta so the journal
// stays readable by a previous binary; this binary keeps them in the
// guards table only.
const GuardMetaPrefix = "guard:"

// RolloutMetaPrefix is the Mutation.Meta key prefix of this node's Rollout
// decisions: `rollout:<rollout uid>:<distribution
// digest>` set to the JSON of a RolloutRecord, or "" to remove it. Kept in
// the rollouts table only.
const RolloutMetaPrefix = "rollout:"

// Guard states. A guard is open while committed or ready.
const (
	GuardCommitted  = "committed"
	GuardReady      = "ready"
	GuardConfirmed  = "confirmed"
	GuardRolledBack = "rolled-back"
)

// GuardKindChange is the kind of a guard row covering one remote generation
// (requests, Distributions, removals, Rollout rollbacks). Self-update rows
// have kind "self-update".
const GuardKindChange = "change"

// Guard is the durable record of one lockout guard attempt.
type Guard struct {
	// Attempt is a random identifier fixed at commit; with Gen it is what a
	// confirm must name.
	Attempt string `json:"attempt"`
	// Gen is the guarded generation; 0 in the record committed with that
	// generation means that generation.
	Gen       uint64 `json:"gen"`
	PrevGen   uint64 `json:"prevGen"`
	Principal string `json:"principal"`
	// Subject is the request digest or the Distribution digest the
	// generation carried out; SubjectKind says which.
	Subject     string `json:"subject"`
	SubjectKind string `json:"subjectKind"`
	State       string `json:"state"`
	// Window is the confirm window in nanoseconds.
	Window int64 `json:"window"`
	// Wall times in unix nanoseconds, for display only: deadlines are
	// enforced on the monotonic clock and any restart with an open guard
	// rolls it back.
	CommittedAt     int64 `json:"committedAt"`
	ReadyDeadline   int64 `json:"readyDeadline"`
	ReadyAt         int64 `json:"readyAt,omitempty"`
	ConfirmDeadline int64 `json:"confirmDeadline,omitempty"`
	ClosedAt        int64 `json:"closedAt,omitempty"`
	// Retained are the before digests the generation retains so a rollback
	// can restore them; they are released when the guard closes.
	Retained []string `json:"retained,omitempty"`
	// Restore are the applied Distribution records before the generation
	// and Drop the digests of records it added; a rollback puts them back.
	Restore []Applied `json:"restore,omitempty"`
	Drop    []string  `json:"drop,omitempty"`
	// Rollout is "<rollout uid>:<distribution digest>" when the generation
	// was a Rollout attempt's candidate.
	Rollout string `json:"rollout,omitempty"`
	// RolloutPrev is this node's Rollout record as it was before the
	// generation, which carried out onFailure; a rollback of the guard
	// keeps the failure final and halts the attempt on this node.
	RolloutPrev *RolloutRecord `json:"rolloutPrev,omitempty"`
	Reason      string         `json:"reason,omitempty"`
}

// Open reports whether the guard still holds remote commits.
func (g *Guard) Open() bool { return g.State == GuardCommitted || g.State == GuardReady }

// GuardMeta encodes a guard record for Mutation.Meta.
func GuardMeta(g Guard) (string, string) {
	b, _ := json.Marshal(g)
	return GuardMetaPrefix + g.Attempt, string(b)
}

func checkGuard(attempt, value string) error {
	if !object.IsBase32ID(attempt) {
		return fmt.Errorf("guard attempt %q", attempt)
	}
	if value == "" {
		return nil
	}
	var g Guard
	if err := json.Unmarshal([]byte(value), &g); err != nil {
		return err
	}
	if g.Attempt != attempt || object.CanonicalKey(g.Principal) != nil {
		return fmt.Errorf("guard record for %s is malformed", attempt)
	}
	switch g.State {
	case GuardCommitted, GuardReady, GuardConfirmed, GuardRolledBack:
	default:
		return fmt.Errorf("guard state %q", g.State)
	}
	return nil
}

func applyGuard(tx *sql.Tx, attempt, value string, gen uint64) error {
	if _, err := tx.Exec(`DELETE FROM guards WHERE kind=? AND attempt=?`, GuardKindChange, attempt); err != nil {
		return err
	}
	if value == "" {
		return nil
	}
	var g Guard
	if err := json.Unmarshal([]byte(value), &g); err != nil {
		return err
	}
	if g.Gen == 0 {
		g.Gen = gen
	}
	detail, err := json.Marshal(g)
	if err != nil {
		return err
	}
	_, err = tx.Exec(`INSERT INTO guards(kind,principal,attempt,prev_gen,new_gen,ready_deadline,confirm_deadline,ready_at,state,detail)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, GuardKindChange, g.Principal, g.Attempt, g.PrevGen, g.Gen, g.ReadyDeadline,
		g.ConfirmDeadline, g.ReadyAt, g.State, string(detail))
	return err
}

// Guards lists the change guards, oldest first.
func (s *Store) Guards() ([]*Guard, error) {
	rows, err := s.db.Query(`SELECT detail FROM guards WHERE kind=? ORDER BY new_gen`, GuardKindChange)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Guard
	for rows.Next() {
		var detail string
		if err := rows.Scan(&detail); err != nil {
			return nil, err
		}
		var g Guard
		if err := json.Unmarshal([]byte(detail), &g); err != nil {
			return nil, err
		}
		out = append(out, &g)
	}
	return out, rows.Err()
}

// GuardByAttempt reads one change guard.
func (s *Store) GuardByAttempt(attempt string) (*Guard, error) {
	var detail string
	err := s.db.QueryRow(`SELECT detail FROM guards WHERE kind=? AND attempt=?`, GuardKindChange, attempt).Scan(&detail)
	if err != nil {
		return nil, notFound(err)
	}
	var g Guard
	return &g, json.Unmarshal([]byte(detail), &g)
}

// RolloutRecord is this node's journaled progress on one Rollout attempt.
type RolloutRecord struct {
	Rollout string `json:"rollout"` // Rollout uid
	Digest  string `json:"digest"`  // Distribution digest
	Name    string `json:"name"`
	Creator string `json:"creator"`
	// Decision is "applied" until a final decision: healthy, failed,
	// refused, rolled-back.
	Decision string `json:"decision"`
	Detail   string `json:"detail,omitempty"`
	// At is the wall time of the decision, unix nanoseconds (for display;
	// a clock step makes it unordered).
	At int64 `json:"at"`
	// Seq is this node's journaled order of its Rollout records: a higher
	// one was written later whatever the wall clock did.
	Seq int64 `json:"seq,omitempty"`
	// Handled records that this node carried out onFailure for the
	// attempt: "rolled-back", "halted" or "rollback-impossible".
	Handled string `json:"handled,omitempty"`
}

// Rollout decisions.
const (
	RolloutApplied    = "applied"
	RolloutHealthy    = "healthy"
	RolloutFailed     = "failed"
	RolloutRefused    = "refused"
	RolloutRolledBack = "rolled-back"
)

// RolloutFinal reports whether a decision is final for the attempt.
func RolloutFinal(d string) bool {
	return d == RolloutHealthy || d == RolloutFailed || d == RolloutRefused || d == RolloutRolledBack
}

// RolloutFailure reports whether a decision is a terminal failure.
func RolloutFailure(d string) bool {
	return d == RolloutFailed || d == RolloutRefused || d == RolloutRolledBack
}

// RolloutMeta encodes a Rollout record for Mutation.Meta.
func RolloutMeta(r RolloutRecord) (string, string) {
	b, _ := json.Marshal(r)
	return RolloutMetaPrefix + r.Rollout + ":" + r.Digest, string(b)
}

func checkRollout(key, value string) error {
	uid, digest, ok := strings.Cut(key, ":")
	if !ok || !object.IsBase32ID(uid) {
		return fmt.Errorf("rollout record key %q", key)
	}
	if _, err := object.ParseDigest(digest); err != nil {
		return err
	}
	if value == "" {
		return nil
	}
	var r RolloutRecord
	if err := json.Unmarshal([]byte(value), &r); err != nil {
		return err
	}
	if r.Rollout != uid || r.Digest != digest {
		return fmt.Errorf("rollout record for %s is malformed", key)
	}
	switch r.Decision {
	case RolloutApplied, RolloutHealthy, RolloutFailed, RolloutRefused, RolloutRolledBack:
	default:
		return fmt.Errorf("rollout decision %q", r.Decision)
	}
	return nil
}

func applyRollout(tx *sql.Tx, key, value string) error {
	uid, digest, _ := strings.Cut(key, ":")
	if value == "" {
		_, err := tx.Exec(`DELETE FROM rollouts WHERE rollout_uid=? AND dist_digest=?`, uid, digest)
		return err
	}
	var r RolloutRecord
	if err := json.Unmarshal([]byte(value), &r); err != nil {
		return err
	}
	_, err := tx.Exec(`INSERT INTO rollouts(rollout_uid,dist_digest,decision,evidence) VALUES(?,?,?,?)
		ON CONFLICT(rollout_uid,dist_digest) DO UPDATE SET decision=excluded.decision, evidence=excluded.evidence`,
		uid, digest, r.Decision, value)
	return err
}

// RolloutRecords lists this node's Rollout decisions.
func (s *Store) RolloutRecords() ([]*RolloutRecord, error) {
	rows, err := s.db.Query(`SELECT evidence FROM rollouts WHERE evidence<>'' ORDER BY rollout_uid, dist_digest`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*RolloutRecord
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var r RolloutRecord
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		out = append(out, &r)
	}
	return out, rows.Err()
}

// RolloutRecordFor reads one decision.
func (s *Store) RolloutRecordFor(uid, digest string) (*RolloutRecord, error) {
	var raw string
	err := s.db.QueryRow(`SELECT evidence FROM rollouts WHERE rollout_uid=? AND dist_digest=?`, uid, digest).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var r RolloutRecord
	return &r, json.Unmarshal([]byte(raw), &r)
}
