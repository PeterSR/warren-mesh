// Package invite is the one-time code a member hands to a new node so it can
// join: which mesh, a route to the inviting node, the inviter's key (so the
// new node knows it reached the right mesh), and a secret.
package invite

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const prefix = "wrn1."

// Code is what an invite carries.
type Code struct {
	Mesh      string `json:"mesh"`
	Node      string `json:"node,omitempty"` // the name the new node will have; empty: its own
	Component string `json:"component"`      // link component of the route, e.g. "ts"
	Address   string `json:"address"`        // route address of the inviter
	Inviter   string `json:"inviter"`        // inviter's key fingerprint
	Secret    string `json:"secret"`
}

// String encodes c.
func (c Code) String() string {
	b, _ := json.Marshal(c)
	return prefix + base64.RawURLEncoding.EncodeToString(b)
}

// Parse decodes a code.
func Parse(s string) (Code, error) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(s), prefix)
	if !ok {
		return Code{}, errors.New("invite: not a wrn1 code")
	}
	b, err := base64.RawURLEncoding.DecodeString(rest)
	if err != nil {
		return Code{}, fmt.Errorf("invite: %w", err)
	}
	var c Code
	if err := json.Unmarshal(b, &c); err != nil {
		return Code{}, fmt.Errorf("invite: %w", err)
	}
	if c.Mesh == "" || c.Inviter == "" || c.Secret == "" || c.Address == "" {
		return Code{}, errors.New("invite: incomplete code")
	}
	return c, nil
}

// Pending is an issued invite, as the inviter keeps it.
type Pending struct {
	Node    string    `json:"node"`
	Hash    string    `json:"hash"` // sha256 of the secret
	Expires time.Time `json:"expires"`
	Retain  bool      `json:"retain,omitempty"`
	UsedBy  string    `json:"used_by,omitempty"` // key fingerprint that redeemed it
	// Sponsored: the invite is spent. The sponsor sets it, durably, right
	// before it signs the key's endorsement, and clears it only if the
	// signing failed and the key did not become a member. A spent invite
	// refuses every key from then on: a key that is a member needs no
	// invite to be answered again, and one that was revoked must not be let
	// back in by it.
	Sponsored bool `json:"sponsored,omitempty"`
}

// Book holds the invites a node issued. Safe for concurrent use.
type Book struct {
	mu   sync.Mutex
	list []Pending
	now  func() time.Time
	save func([]Pending) error
}

// NewBook makes a book with the given invites; save, if set, is called with
// the whole list after each change.
func NewBook(list []Pending, now func() time.Time, save func([]Pending)) *Book {
	var durable func([]Pending) error
	if save != nil {
		durable = func(list []Pending) error { save(list); return nil }
	}
	return NewDurableBook(list, now, durable)
}

// NewDurableBook propagates storage failures and rolls back an unsuccessful write.
func NewDurableBook(list []Pending, now func() time.Time, save func([]Pending) error) *Book {
	if now == nil {
		now = time.Now
	}
	return &Book{list: list, now: now, save: save}
}

// Ensure records the single invite for a burrow attempt. The caller has
// already saved the random secret in its private attempt file. A redeemed
// binding is kept after expiry until the operator verifies membership and
// finishes; an unredeemed one expires after an hour like any invite.
func (b *Book) Ensure(c Code) (Pending, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prune()
	h := hash(c.Secret)
	for _, p := range b.list {
		if p.Hash != h {
			continue
		}
		if !p.Retain || p.Node != c.Node {
			return Pending{}, ErrInvalid
		}
		return p, nil
	}
	p := Pending{Node: c.Node, Hash: h, Expires: b.now().Add(time.Hour), Retain: true}
	b.list = append(b.list, p)
	if err := b.persist(); err != nil {
		b.list = b.list[:len(b.list)-1]
		return Pending{}, err
	}
	return p, nil
}

// Find returns the retained burrow invite for secret, expired or not.
func (b *Book) Find(secret string) (Pending, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prune()
	h := hash(secret)
	for _, p := range b.list {
		if p.Hash == h && p.Retain {
			return p, true
		}
	}
	return Pending{}, false
}

// Finish ends a burrow attempt's hold on its invite. A redeemed invite is
// released and pruned when it expires; one nobody redeemed is dropped now.
func (b *Book) Finish(secret string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	h := hash(secret)
	for i, p := range b.list {
		if p.Hash != h || !p.Retain {
			continue
		}
		old := append([]Pending(nil), b.list...)
		if p.UsedBy != "" {
			b.list[i].Retain = false
		} else {
			b.list = append(b.list[:i], b.list[i+1:]...)
		}
		if err := b.persist(); err != nil {
			b.list = old
			return err
		}
		return nil
	}
	return nil
}

// Issue makes a new invite for node, valid for ttl.
func (b *Book) Issue(c Code, ttl time.Duration) (Code, error) {
	var sec [24]byte
	if _, err := rand.Read(sec[:]); err != nil {
		return Code{}, err
	}
	c.Secret = base64.RawURLEncoding.EncodeToString(sec[:])
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prune()
	b.list = append(b.list, Pending{Node: c.Node, Hash: hash(c.Secret), Expires: b.now().Add(ttl)})
	if err := b.persist(); err != nil {
		b.list = b.list[:len(b.list)-1]
		return Code{}, err
	}
	return c, nil
}

// ErrInvalid is any refusal of a secret.
var ErrInvalid = errors.New("invite: unknown, expired or already used")

// RetainRedeemed is how long a redeemed burrow invite is kept after it
// expires, waiting for the operator to finish the attempt. A burrow that is
// abandoned for longer than this loses the binding; the next run starts a
// fresh invite.
const RetainRedeemed = 7 * 24 * time.Hour

// Redeem checks secret for a node with key fp and marks it used. Redeeming
// again with the same key before it expires succeeds (a lost reply can be
// retried); another key is refused. It returns the node name the invite
// was issued for.
func (b *Book) Redeem(secret, fp string) (string, error) {
	return b.redeem(secret, fp, true)
}

// Check is Redeem without the binding: it says whether fp could redeem
// secret now. A caller that still has to vet the node calls Check first and
// Redeem only once the node is admitted, so a refused join leaves the
// invite unbound.
func (b *Book) Check(secret, fp string) (string, error) {
	return b.redeem(secret, fp, false)
}

func (b *Book) redeem(secret, fp string, bind bool) (string, error) {
	h := hash(secret)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prune()
	for i := range b.list {
		p := &b.list[i]
		if subtle.ConstantTimeCompare([]byte(p.Hash), []byte(h)) != 1 {
			continue
		}
		if !b.now().Before(p.Expires) || p.Sponsored || (p.UsedBy != "" && p.UsedBy != fp) {
			return "", ErrInvalid
		}
		if bind && p.UsedBy == "" {
			p.UsedBy = fp
			if err := b.persist(); err != nil {
				p.UsedBy = ""
				return "", err
			}
		}
		return p.Node, nil
	}
	return "", ErrInvalid
}

// ErrInUse is a Spend of an invite that this key already spent: another
// join by the same key holds it, or has finished with it. The caller asks
// the key to retry; by then it is a member or the invite is free again.
var ErrInUse = errors.New("invite: being used by another join of this key")

// Spend marks the invite bound to fp as spent, before the sponsor signs
// fp's endorsement. It is a compare-and-set: of two joins by the same key
// only one spends it (the other gets ErrInUse), and a secret that is not
// bound to fp is refused with ErrInvalid. The mark is saved before Spend
// returns; if the save fails the row stays bound and unspent and the error
// is returned, so the join is refused and may be retried.
func (b *Book) Spend(secret, fp string) error {
	h := hash(secret)
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.list {
		p := &b.list[i]
		if subtle.ConstantTimeCompare([]byte(p.Hash), []byte(h)) != 1 || p.UsedBy != fp || fp == "" {
			continue
		}
		if p.Sponsored {
			return ErrInUse
		}
		p.Sponsored = true
		if err := b.persist(); err != nil {
			p.Sponsored = false
			return err
		}
		return nil
	}
	return ErrInvalid
}

// Unspend clears the mark Spend set, for a join whose endorsement was never
// signed. If the save fails the mark stays, in memory too: an invite that
// may have been used is never made usable again by a failed write.
func (b *Book) Unspend(secret, fp string) error {
	h := hash(secret)
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.list {
		p := &b.list[i]
		if subtle.ConstantTimeCompare([]byte(p.Hash), []byte(h)) != 1 || p.UsedBy != fp || !p.Sponsored {
			continue
		}
		p.Sponsored = false
		if err := b.persist(); err != nil {
			p.Sponsored = true
			return err
		}
		return nil
	}
	return nil
}

// List is the current invites.
func (b *Book) List() []Pending {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prune()
	return append([]Pending(nil), b.list...)
}

// prune drops expired invites. A retained burrow invite that was redeemed
// stays until Finish, so a retried burrow can still learn the redeeming
// key, but at most RetainRedeemed past its expiry; one that expired
// unredeemed can never be used and goes.
func (b *Book) prune() {
	now := b.now()
	out := b.list[:0]
	for _, p := range b.list {
		if now.Before(p.Expires) || (p.Retain && p.UsedBy != "" && now.Before(p.Expires.Add(RetainRedeemed))) {
			out = append(out, p)
		}
	}
	b.list = out
}

func (b *Book) persist() error {
	if b.save == nil {
		return nil
	}
	return b.save(append([]Pending(nil), b.list...))
}

func hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
