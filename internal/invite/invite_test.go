package invite

import (
	"errors"
	"testing"
	"time"
)

func TestIssueParseRedeem(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	var saved []Pending
	b := NewBook(nil, func() time.Time { return now }, func(p []Pending) { saved = p })
	c, err := b.Issue(Code{Mesh: "home", Node: "server", Component: "ts", Address: "100.64.0.10:7778", Inviter: "ed25519:x"}, 15*time.Minute)
	if err != nil || len(saved) != 1 {
		t.Fatal(err)
	}
	p, err := Parse(c.String())
	if err != nil || p != c {
		t.Fatalf("parse: %v %+v", err, p)
	}
	if n, err := b.Redeem(p.Secret, "ed25519:k1"); err != nil || n != "server" {
		t.Fatal(err)
	}
	if _, err := b.Redeem(p.Secret, "ed25519:k1"); err != nil {
		t.Fatal("same key retry refused")
	}
	if _, err := b.Redeem(p.Secret, "ed25519:k2"); !errors.Is(err, ErrInvalid) {
		t.Fatal("another key accepted")
	}
	now = now.Add(16 * time.Minute)
	if _, err := b.Redeem(p.Secret, "ed25519:k1"); !errors.Is(err, ErrInvalid) {
		t.Fatal("expired accepted")
	}
	if _, err := b.Redeem("nope", "ed25519:k1"); !errors.Is(err, ErrInvalid) {
		t.Fatal("bad secret accepted")
	}
	if _, err := Parse("wrn1.!!"); err == nil {
		t.Fatal("garbage parsed")
	}
}

func TestBurrowInviteLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	var saved []Pending
	b := NewDurableBook(nil, func() time.Time { return now }, func(p []Pending) error { saved = p; return nil })
	c := Code{Mesh: "m", Node: "beta", Component: "tcp", Address: "a:1", Inviter: "ed25519:x", Secret: "s1"}
	p, err := b.Ensure(c)
	if err != nil || !p.Retain || len(saved) != 1 {
		t.Fatalf("ensure: %v %+v", err, saved)
	}
	// A retry with the same secret reuses the one invite.
	if again, err := b.Ensure(c); err != nil || again != p || len(b.List()) != 1 {
		t.Fatalf("ensure again: %v %+v", err, b.List())
	}
	other := c
	other.Node = "gamma"
	if _, err := b.Ensure(other); !errors.Is(err, ErrInvalid) {
		t.Fatal("a different node name reused the secret")
	}
	if _, err := b.Redeem("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Redeem("s1", "ed25519:k2"); !errors.Is(err, ErrInvalid) {
		t.Fatal("a second key redeemed a burrow invite")
	}
	// After expiry the redeemed binding is still found, but not redeemable.
	now = now.Add(2 * time.Hour)
	if got, ok := b.Find("s1"); !ok || got.UsedBy != "ed25519:k1" {
		t.Fatalf("redeemed binding lost: %+v", got)
	}
	if _, err := b.Redeem("s1", "ed25519:k1"); !errors.Is(err, ErrInvalid) {
		t.Fatal("expired invite redeemed")
	}
	if err := b.Finish("s1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := b.Find("s1"); ok || len(b.List()) != 0 {
		t.Fatal("finished invite kept after expiry")
	}

	// An unredeemed burrow invite expires and is pruned like any invite.
	c.Secret = "s2"
	if _, err := b.Ensure(c); err != nil {
		t.Fatal(err)
	}
	now = now.Add(61 * time.Minute)
	if _, ok := b.Find("s2"); ok || len(b.List()) != 0 {
		t.Fatal("expired unredeemed burrow invite kept")
	}

	// A failed write leaves no invite behind.
	failing := NewDurableBook(nil, func() time.Time { return now }, func([]Pending) error { return errors.New("disk full") })
	if _, err := failing.Ensure(c); err == nil || len(failing.List()) != 0 {
		t.Fatal("unsaved invite kept")
	}
}

func TestCheckDoesNotBind(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	b := NewDurableBook(nil, func() time.Time { return now }, nil)
	c := Code{Mesh: "m", Node: "beta", Component: "tcp", Address: "a:1", Inviter: "ed25519:x", Secret: "s1"}
	if _, err := b.Ensure(c); err != nil {
		t.Fatal(err)
	}
	if n, err := b.Check("s1", "ed25519:k1"); err != nil || n != "beta" {
		t.Fatalf("check: %q %v", n, err)
	}
	if p, _ := b.Find("s1"); p.UsedBy != "" {
		t.Fatal("check bound the invite")
	}
	if _, err := b.Redeem("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Check("s1", "ed25519:k2"); !errors.Is(err, ErrInvalid) {
		t.Fatal("check accepted another key")
	}
}

func TestRedeemedRetainedRowsAreCapped(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	b := NewDurableBook(nil, func() time.Time { return now }, nil)
	c := Code{Mesh: "m", Node: "beta", Component: "tcp", Address: "a:1", Inviter: "ed25519:x", Secret: "s1"}
	if _, err := b.Ensure(c); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Redeem("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour + RetainRedeemed - time.Minute)
	if _, ok := b.Find("s1"); !ok {
		t.Fatal("redeemed row dropped before its maximum age")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := b.Find("s1"); ok || len(b.List()) != 0 {
		t.Fatal("abandoned redeemed row kept past its maximum age")
	}
}

func TestFinishDropsUnredeemedAttempt(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	b := NewDurableBook(nil, func() time.Time { return now }, nil)
	c := Code{Mesh: "m", Node: "beta", Component: "tcp", Address: "a:1", Inviter: "ed25519:x", Secret: "s1"}
	if _, err := b.Ensure(c); err != nil {
		t.Fatal(err)
	}
	if err := b.Finish("s1"); err != nil {
		t.Fatal(err)
	}
	if len(b.List()) != 0 {
		t.Fatal("unredeemed attempt invite kept after finish")
	}
}

func TestSpentInviteRefusesEveryKey(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	b := NewDurableBook(nil, func() time.Time { return now }, nil)
	c := Code{Mesh: "m", Node: "beta", Component: "tcp", Address: "a:1", Inviter: "ed25519:x", Secret: "s1"}
	if _, err := b.Ensure(c); err != nil {
		t.Fatal(err)
	}
	// Bound but not spent: the same key may come again.
	if _, err := b.Redeem("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Redeem("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	// A different key cannot spend it.
	if err := b.Spend("s1", "ed25519:k2"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("another key spent the invite: %v", err)
	}
	if p, _ := b.Find("s1"); p.Sponsored {
		t.Fatal("another key spent the invite")
	}
	if err := b.Spend("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	// Spending is a compare-and-set: a second join by the same key loses.
	if err := b.Spend("s1", "ed25519:k1"); !errors.Is(err, ErrInUse) {
		t.Fatalf("spent twice: %v", err)
	}
	for _, fp := range []string{"ed25519:k1", "ed25519:k2"} {
		if _, err := b.Redeem("s1", fp); !errors.Is(err, ErrInvalid) {
			t.Fatalf("spent invite redeemed by %s", fp)
		}
		if _, err := b.Check("s1", fp); !errors.Is(err, ErrInvalid) {
			t.Fatalf("spent invite checked by %s", fp)
		}
	}
	if p, ok := b.Find("s1"); !ok || !p.Sponsored || p.UsedBy != "ed25519:k1" {
		t.Fatalf("spent row lost: %+v", p)
	}
	// A signing that failed gives the invite back to the same key.
	if err := b.Unspend("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Check("s1", "ed25519:k1"); err != nil {
		t.Fatalf("unspent invite refused its key: %v", err)
	}
}

// A mark that cannot be saved is not set; a clear that cannot be saved is
// not made either. Both fail towards the invite staying unusable.
func TestSpendIsDurableBothWays(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	fail := false
	var saved []Pending
	b := NewDurableBook(nil, func() time.Time { return now }, func(p []Pending) error {
		if fail {
			return errors.New("disk full")
		}
		saved = p
		return nil
	})
	c := Code{Mesh: "m", Component: "tcp", Address: "a:1", Inviter: "ed25519:x", Secret: "s1"}
	if _, err := b.Ensure(c); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Redeem("s1", "ed25519:k1"); err != nil {
		t.Fatal(err)
	}
	fail = true
	if err := b.Spend("s1", "ed25519:k1"); err == nil {
		t.Fatal("a mark that was not saved succeeded")
	}
	if p, _ := b.Find("s1"); p.Sponsored || p.UsedBy != "ed25519:k1" {
		t.Fatalf("an unsaved mark is held: %+v", p)
	}
	fail = false
	if err := b.Spend("s1", "ed25519:k1"); err != nil || len(saved) != 1 || !saved[0].Sponsored {
		t.Fatalf("mark not saved: %v %+v", err, saved)
	}
	fail = true
	if err := b.Unspend("s1", "ed25519:k1"); err == nil {
		t.Fatal("an unsaved clear succeeded")
	}
	if p, _ := b.Find("s1"); !p.Sponsored {
		t.Fatal("a clear that was not saved made the invite usable")
	}
}
