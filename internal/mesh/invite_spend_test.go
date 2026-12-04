package mesh

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/admission"
	"github.com/warren-mesh/warren-mesh/internal/invite"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

// inviteRow is the sponsor's row for an invite secret.
func inviteRow(n *tnode, secret string) (invite.Pending, bool) {
	for _, p := range n.invites.List() {
		if sum := sha256.Sum256([]byte(secret)); p.Hash == hex.EncodeToString(sum[:]) {
			return p, true
		}
	}
	return invite.Pending{}, false
}

func revokeMember(t *testing.T, sponsor, member *tnode) {
	t.Helper()
	revoke := object.Object{APIVersion: object.GroupWarren, Kind: object.KindEndorsement,
		Metadata: object.Metadata{Scope: sponsor.Self(), Name: object.EndorsementName(member.Self(), "member")}}
	if _, err := sponsor.Engine().Publish(revoke, true); err != nil {
		t.Fatal(err)
	}
	if sponsor.knows(member) {
		t.Fatal("the revoke did not take")
	}
}

// sameKeyNode opens a fresh node, with its own state, holding the node key
// of like.
func sameKeyNode(t *testing.T, ctx context.Context, name string, like *tnode) *tnode {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "wm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	raw, err := os.ReadFile(filepath.Join(like.cfg.StateDir, "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "s")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "node.key"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	n := openNode(t, ctx, name, state, filepath.Join(root, "r"))
	if n.Self() != like.Self() {
		t.Fatal("the copied key was not used")
	}
	return n
}

// replaceBook swaps the sponsor's invite book for one with the same rows
// whose saves go through save.
func replaceBook(n *tnode, save func([]invite.Pending) error) {
	n.invites = invite.NewDurableBook(n.invites.List(), nil, save)
}

func spent(list []invite.Pending) bool {
	return slices.ContainsFunc(list, func(p invite.Pending) bool { return p.Sponsored })
}

// The sponsor commits the endorsement and dies before it answers. The
// invite was spent before the signing, so once the key is revoked a fresh
// node holding it cannot use the same code to be signed again.
func TestCrashAfterSigningKeepsInviteSpent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	// The admission check arms the crash: the next store commit is the
	// endorsement the sponsor signs for this join.
	var armed, crashed atomic.Bool
	admit = func(_ context.Context, c admission.Check) []admission.Verdict {
		if c.Direction == "in" {
			armed.Store(true)
		}
		return nil
	}
	defer func() { admit = nil }()
	faults := &store.Faults{At: func(point string) error {
		if point == store.PointDBAfterCommit && armed.CompareAndSwap(true, false) {
			crashed.Store(true)
			return errors.New("crash")
		}
		return nil
	}}
	actx, stopA := context.WithCancel(ctx)
	a := openNodeWith(t, actx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"), func(c *Config) { c.StoreOptions.Faults = faults })
	b := startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err == nil {
		t.Fatal("joined though the sponsor died before answering")
	}
	if !crashed.Load() {
		t.Fatal("the crash point was not reached")
	}
	// The signing failed as far as the sponsor knows; the invite stays
	// spent all the same.
	if p, ok := inviteRow(a, code.Secret); !ok || !p.Sponsored || p.UsedBy != b.Self() {
		t.Fatalf("invite not spent after the crash: %+v %v", p, ok)
	}
	stopA()
	_ = a.Close()

	a2 := openNode(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	if !a2.knows(b) {
		t.Fatal("the endorsement was not committed before the crash")
	}
	if p, ok := inviteRow(a2, code.Secret); !ok || !p.Sponsored || p.UsedBy != b.Self() {
		t.Fatalf("invite not spent after a restart: %+v %v", p, ok)
	}
	revokeMember(t, a2, b)
	// The restarted sponsor listens on a new port, once its link plugin is
	// up; the code is the same.
	var route invite.Code
	lastErr := ""
	testwait.For(t, "the restarted sponsor's link to advertise an address", func() bool {
		var err error
		route, err = a2.inviteRoute("", "tcp")
		if err != nil && err.Error() != lastErr {
			// Shown with the failure if the wait times out.
			lastErr = err.Error()
			t.Logf("inviteRoute: %v", err)
		}
		return err == nil
	})
	code.Address = route.Address
	c := sameKeyNode(t, ctx, "server", b)
	a2.sees(c)
	c.sees(a2)
	waitLink(t, a2)
	waitLink(t, c)
	if err := c.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err == nil {
		t.Fatal("a revoked key was signed again with its invite")
	}
	if a2.knows(c) {
		t.Fatal("a revoked key is a member again")
	}
}

// The mark cannot be saved: the join is refused as unavailable, the row
// stays bound to the key and unspent, the same key gets in on a retry and
// another key never does.
func TestUnsavedSpendRefusesJoin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "other")
	a.sees(b, c)
	b.sees(a)
	c.sees(a)
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	a.Init("laptop")
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var fail atomic.Bool
	fail.Store(true)
	replaceBook(a, func(list []invite.Pending) error {
		if fail.Load() && spent(list) {
			return errors.New("disk full")
		}
		return nil
	})
	err = b.Join(ctx, JoinOptions{Code: &code, Wait: 3 * time.Second})
	if err == nil {
		t.Fatal("joined though the invite could not be marked used")
	}
	if !upgrade.IsCode(err, "not-available") {
		t.Fatalf("want a not-available refusal: %v", err)
	}
	if p, ok := inviteRow(a, code.Secret); !ok || p.Sponsored || p.UsedBy != b.Self() {
		t.Fatalf("row after a failed mark: %+v %v", p, ok)
	}
	if a.knows(b) {
		t.Fatal("a key was signed without a saved mark")
	}
	if err := c.Join(ctx, JoinOptions{Code: &code, Wait: 3 * time.Second}); err == nil {
		t.Fatal("another key used an invite bound to the first")
	}
	fail.Store(false)
	if err := b.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err != nil {
		t.Fatalf("the same key could not retry: %v", err)
	}
	if p, _ := inviteRow(a, code.Secret); !p.Sponsored || p.UsedBy != b.Self() {
		t.Fatalf("row after the retry: %+v", p)
	}
}

// The signing fails before anything is signed (the name is taken): the mark
// is cleared and the same key can use the invite once the name is free.
func TestFailedSigningReturnsInvite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "server")
	a.sees(b, c)
	b.sees(a)
	c.sees(a)
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	a.Init("laptop")
	first, _ := a.Invite("", "tcp", time.Minute)
	if err := b.Join(ctx, JoinOptions{Code: &first}); err != nil {
		t.Fatal(err)
	}
	code, _ := a.Invite("", "tcp", time.Minute)
	if err := c.Join(ctx, JoinOptions{Code: &code, Wait: 3 * time.Second}); err == nil {
		t.Fatal("a second node called server was admitted")
	}
	if p, ok := inviteRow(a, code.Secret); !ok || p.Sponsored || p.UsedBy != c.Self() {
		t.Fatalf("row after a failed signing: %+v %v", p, ok)
	}
	revokeMember(t, a, b)
	if err := c.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err != nil {
		t.Fatalf("the same key could not use its invite once the name was free: %v", err)
	}
	if p, _ := inviteRow(a, code.Secret); !p.Sponsored {
		t.Fatal("invite not spent after the admission")
	}
}

// The signing reports an error after the endorsement was committed: the key
// is a member, so the mark stays.
func TestSigningErrorKeepsInviteSpent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	a.Init("laptop")
	code, _ := a.Invite("", "tcp", time.Minute)
	if _, err := a.invites.Redeem(code.Secret, b.Self()); err != nil {
		t.Fatal(err)
	}
	req := peer.JoinRequest{Key: b.Self(), Mesh: a.Mesh(), Name: "server", Secret: code.Secret}
	done, err := a.sponsoring(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Engine().Sponsor(b.Self(), "server", "invite"); err != nil {
		t.Fatal(err)
	}
	done(errors.New("failed after the endorsement committed"))
	if p, _ := inviteRow(a, code.Secret); !p.Sponsored {
		t.Fatal("the mark was cleared for a key that is a member")
	}
	// The mirror case: nothing was signed, the mark goes.
	other, _ := a.Invite("", "tcp", time.Minute)
	if _, err := a.invites.Redeem(other.Secret, "ed25519:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"); err != nil {
		t.Fatal(err)
	}
	done, err = a.sponsoring(peer.JoinRequest{Key: "ed25519:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", Name: "x", Secret: other.Secret})
	if err != nil {
		t.Fatal(err)
	}
	done(errors.New("failed before signing"))
	if p, _ := inviteRow(a, other.Secret); p.Sponsored {
		t.Fatal("the mark stayed though nothing was signed")
	}
}

// The joiner loses the answer after the sponsor signed: it asks again and
// is answered as a member, with nothing spent twice.
func TestLostJoinAnswerRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	a.Init("laptop")
	code, _ := a.Invite("", "tcp", time.Minute)
	jctx, drop := context.WithCancel(ctx)
	var signed atomic.Int32
	a.afterSponsor = func(_ peer.JoinRequest, err error) {
		if err == nil && signed.Add(1) == 1 {
			drop()                             // the joiner hangs up before the answer is written
			time.Sleep(300 * time.Millisecond) // testwait:ok deliberate delay: the answer is held back so the hangup is seen first
		}
	}
	if err := b.Join(jctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err == nil {
		t.Fatal("the answer was not lost")
	}
	if b.Mesh() != "" || !a.knows(b) {
		t.Fatal("expected a signed key whose node did not learn it")
	}
	if err := b.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err != nil {
		t.Fatalf("retry after a lost answer: %v", err)
	}
	if b.Mesh() != a.Mesh() {
		t.Fatal("not joined")
	}
	if p, _ := inviteRow(a, code.Secret); !p.Sponsored || p.UsedBy != b.Self() {
		t.Fatalf("row after the retry: %+v", p)
	}
	if n := signed.Load(); n != 1 {
		t.Fatalf("the invite was spent %d times", n)
	}
}

// Joins with one secret at once: two keys make exactly one member; one key
// twice makes it a member with the invite spent once.
func TestConcurrentJoinsWithOneInvite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Hold each join at the admission check until both have reached it.
	var mu sync.Mutex
	arrived := 0
	all := make(chan struct{})
	admit = func(ctx context.Context, c admission.Check) []admission.Verdict {
		if c.Direction != "in" {
			return nil
		}
		mu.Lock()
		if arrived++; arrived%2 == 0 {
			close(all)
		}
		wait := all
		mu.Unlock()
		timer := time.NewTimer(testwait.Timeout()) // testwait:ok safety-net timeout, scaled
		defer timer.Stop()
		select {
		case <-wait:
		case <-timer.C:
		}
		return nil
	}
	defer func() { admit = nil }()
	a, c1, c2 := startNode(t, ctx, "laptop"), startNode(t, ctx, "one"), startNode(t, ctx, "two")
	d1 := startNode(t, ctx, "same")
	d2 := sameKeyNode(t, ctx, "same", d1)
	a.sees(c1, c2, d1, d2)
	for _, n := range []*tnode{c1, c2, d1, d2} {
		n.sees(a)
	}
	for _, n := range []*tnode{a, c1, c2, d1, d2} {
		waitLink(t, n)
	}
	a.Init("laptop")

	join := func(code invite.Code, ns ...*tnode) []error {
		errs := make([]error, len(ns))
		var wg sync.WaitGroup
		for i, n := range ns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = n.Join(ctx, JoinOptions{Code: &code, Wait: 8 * time.Second})
			}()
		}
		wg.Wait()
		return errs
	}
	code, _ := a.Invite("", "tcp", time.Minute)
	errs := join(code, c1, c2)
	if (errs[0] == nil) == (errs[1] == nil) || a.knows(c1) == a.knows(c2) {
		t.Fatalf("want exactly one member from two keys: %v, members %v %v", errs, a.knows(c1), a.knows(c2))
	}

	mu.Lock()
	all = make(chan struct{})
	mu.Unlock()
	code, _ = a.Invite("", "tcp", time.Minute)
	var marks atomic.Int32
	was := false
	replaceBook(a, func(list []invite.Pending) error {
		now := slices.ContainsFunc(list, func(p invite.Pending) bool { return p.Sponsored && p.UsedBy == d1.Self() })
		if now && !was {
			marks.Add(1)
		}
		was = now
		return nil
	})
	var spent atomic.Int32
	a.afterSponsor = func(_ peer.JoinRequest, err error) {
		if err == nil {
			spent.Add(1)
		}
	}
	// The join that loses the race is refused (the invite is spent) or
	// answered as a member; the key is a member either way.
	errs = join(code, d1, d2)
	if (errs[0] != nil && errs[1] != nil) || !a.knows(d1) {
		t.Fatalf("one key twice: %v", errs)
	}
	if p, _ := inviteRow(a, code.Secret); !p.Sponsored || p.UsedBy != d1.Self() {
		t.Fatalf("row: %+v", p)
	}
	if n := marks.Load(); n != 1 {
		t.Fatalf("the invite was spent %d times", n)
	}
	if n := spent.Load(); n != 1 {
		t.Fatalf("the invite sponsored %d joins", n)
	}
}
