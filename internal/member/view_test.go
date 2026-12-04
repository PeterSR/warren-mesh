package member

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

func edge(signer, subject, name string, created int64, uid string) Endorsement {
	return claim(signer, subject, "member", name, "", created, uid)
}

func claim(signer, subject, kind, name, value string, created int64, uid string) Endorsement {
	v := &object.Version{
		Digest: object.DigestOf([]byte(signer + "/" + subject + "/" + kind)),
		Payload: object.Payload{Signer: signer, Object: object.Object{
			Metadata: object.Metadata{Created: hlc.Time{Wall: created}, UID: uid},
		}},
	}
	return Endorsement{Version: v, Body: object.EndorsementBody{Subject: subject, Claim: kind, Name: name, Value: value}}
}

func TestNameCollisionAndReservation(t *testing.T) {
	g := edge("root", "root", "root", 1, "genesis")
	a := edge("root", "alice", "shared", 2, "alice")
	b := edge("root", "bob", "shared", 3, "bob")
	an := claim("alice", "alice", "name", "", "shared", 4, "name-a")
	bn := claim("bob", "bob", "name", "", "shared", 4, "name-b")
	v := Build(g.Version, []Endorsement{g, a, b, an}, nil)
	if v.Name("alice") != "shared" || v.Name("bob") != "" || !v.NameReserved("shared", "alice") {
		t.Fatal("admission should reserve the name before Bob claims it")
	}
	v = Build(g.Version, []Endorsement{g, a, b, an, bn}, nil)
	if v.Name("alice") != "" || v.Name("bob") != "" ||
		!slices.Equal(v.NameConflicts()["shared"], []string{"alice", "bob"}) {
		t.Fatal("a shared active name must match nothing")
	}
	v = Build(g.Version, []Endorsement{g, a, b, an, bn}, map[string]Departure{"bob": {}})
	if v.Name("alice") != "shared" || v.NameReserved("shared", "alice") {
		t.Fatal("a departed member still reserved the shared name")
	}
}

func TestSponsorLimitUsesCreatedThenUID(t *testing.T) {
	g := edge("root", "root", "root", 1, "genesis")
	sponsor := edge("root", "sponsor", "sponsor", 2, "sponsor")
	claims := []Endorsement{g, sponsor, edge("sponsor", "late", "late", 4, "000")}
	for i := MaxSponsored - 1; i >= 0; i-- {
		key := fmt.Sprintf("guest-%03d", i)
		claims = append(claims, edge("sponsor", key, key, 3, key))
	}
	v := Build(g.Version, claims, nil)
	if v.CanSponsor("sponsor") || v.Reachable("late") || !v.Active("guest-255") {
		t.Fatal("the 256 lowest-created grants must win")
	}
	claims[2] = edge("sponsor", "first", "first", 3, "000")
	v = Build(g.Version, claims, nil)
	if !v.Active("first") || v.Active("guest-255") || !v.Active("guest-254") {
		t.Fatal("UID did not break the created-time tie at the sponsor cap")
	}
}

func TestMaximumMembershipDepth(t *testing.T) {
	g := edge("root", "root", "root", 1, "genesis")
	claims := []Endorsement{g}
	signer := "root"
	for i := 1; i <= MaxDepth+1; i++ {
		subject := fmt.Sprintf("node-%d", i)
		claims = append(claims, edge(signer, subject, subject, int64(i+1), subject))
		signer = subject
	}
	v := Build(g.Version, claims, nil)
	atLimit := fmt.Sprintf("node-%d", MaxDepth)
	path, ok := v.Path(atLimit)
	if !ok || len(path) != MaxDepth || !v.Active(atLimit) || v.CanSponsor(atLimit) || v.Reachable(signer) {
		t.Fatal("path limits must admit depth 64 and reject depth 65")
	}
}

// bruteFence enumerates simple paths of at most MaxDepth hops over the
// member edges and returns the least bottleneck per subject.
func bruteFence(root string, es []Endorsement) map[string]int64 {
	adj := map[string][]Endorsement{}
	for _, e := range es {
		if e.Body.Claim == "member" {
			adj[e.Version.Signer] = append(adj[e.Version.Signer], e)
		}
	}
	best := map[string]int64{}
	seen := map[string]bool{root: true}
	var dfs func(k string, mx int64, hops int)
	dfs = func(k string, mx int64, hops int) {
		if hops == MaxDepth {
			return
		}
		for _, e := range adj[k] {
			s := e.Body.Subject
			if seen[s] {
				continue
			}
			m := max(mx, e.Version.Object.Metadata.Created.Wall)
			if b, ok := best[s]; !ok || m < b {
				best[s] = m
			}
			seen[s] = true
			dfs(s, m, hops+1)
			seen[s] = false
		}
	}
	dfs(root, 0, 0)
	return best
}

func TestFenceMatchesBruteForceInAnyOrder(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for iter := range 2000 {
		n := 2 + r.Intn(7)
		g := edge("root", "root", "root", 1, "genesis")
		es := []Endorsement{g}
		keys := []string{"root"}
		for i := range n {
			keys = append(keys, fmt.Sprintf("k%d", i))
		}
		for i := range r.Intn(n * 3) {
			a, b := keys[r.Intn(len(keys))], keys[r.Intn(len(keys))]
			e := claim(a, b, "member", b, "", int64(1+r.Intn(5)), fmt.Sprint(i))
			e.Version.Digest[0], e.Version.Digest[1] = byte(i), byte(i>>8)
			es = append(es, e)
		}
		v := Build(g.Version, es, nil)
		shuffled := slices.Clone(es)
		r.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		v2 := Build(g.Version, shuffled, nil)
		want := bruteFence("root", es)
		for _, k := range keys[1:] {
			w, ok := want[k]
			if ok != v.Reachable(k) || (ok && v.Fence(k).Wall != w) || v.Fence(k) != v2.Fence(k) {
				t.Fatalf("iter %d %s: fence %d reachable %v, brute force %d %v", iter, k, v.Fence(k).Wall, v.Reachable(k), w, ok)
			}
		}
	}
}

// A path longer than MaxDepth hops must not lower a fence, even through a
// node that a shortcut makes shallow.
func TestFenceIgnoresTooDeepPaths(t *testing.T) {
	g := edge("root", "root", "root", 1, "genesis")
	claims := []Endorsement{g}
	signer := "root"
	for i := 1; i <= MaxDepth+1; i++ {
		subject := fmt.Sprintf("node-%d", i)
		e := edge(signer, subject, subject, int64(i+1), subject)
		e.Version.Digest[0] = byte(i)
		claims = append(claims, e)
		signer = subject
	}
	shortcut := edge("root", "node-60", "x", 100, "shortcut")
	shortcut.Version.Digest[0] = 0xEE
	v := Build(g.Version, claims, nil)
	if got := v.Fence(fmt.Sprintf("node-%d", MaxDepth)).Wall; got != MaxDepth+1 {
		t.Fatalf("depth %d fence %d", MaxDepth, got)
	}
	v = Build(g.Version, append(claims, shortcut), nil)
	if got := v.Fence("node-65").Wall; got != 100 {
		t.Fatalf("node-65 fence %d, want 100 (the long path does not count)", got)
	}
	if got := v.Fence("node-60").Wall; got != 61 {
		t.Fatalf("node-60 fence %d, want 61", got)
	}
}
