//go:build unix

package daemon

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Rollouts end to end: a creator and two nodes in two
// waves, the second unlisted (the last wave).

func rolloutDist(name, path string, args []string, nodes []any) Manifest {
	m := inlineDist(name, nodes, dobj(object.KindProgram, name, map[string]any{"path": path, "args": args}))
	var spec map[string]any
	_ = json.Unmarshal(m.Spec, &spec)
	spec["rollout"] = "required"
	m.Spec, _ = json.Marshal(spec)
	return m
}

// healthyTimeout is the healthy.timeout of rollouts whose candidates are
// meant to become healthy: a node that misses it fails the attempt, so on a
// loaded runner it must be far beyond the 1s the candidate has to run.
var healthyTimeout = testwait.Timeout().String()

// failingTimeout and failingRunning are the healthy.timeout and
// healthy.running of rollouts whose candidate crashes and must fail by
// missing the timeout. The running window is far beyond any plausible launch
// delay or report lag, so a candidate that dies at once cannot be seen running
// for it by construction, however slow the machine; the timeout leaves it
// room to elapse.
const (
	failingTimeout = "10s"
	failingRunning = "5s"
)

func rollout(name, digest string, waves [][]string, onFailure string, skip ...string) Manifest {
	return rolloutWithin(name, digest, waves, onFailure, "1s", healthyTimeout, skip...)
}

func rolloutWithin(name, digest string, waves [][]string, onFailure, running, timeout string, skip ...string) Manifest {
	spec := map[string]any{"distribution": digest, "waves": waves, "onFailure": onFailure,
		"healthy": map[string]any{"running": running, "timeout": timeout}}
	if len(skip) > 0 {
		spec["skip"] = skip
	}
	return man(object.KindRollout, name, spec)
}

// rolloutState is a node's evidence for an attempt as another node holds it.
func rolloutState(holder, about *enode, name, uid, digest string) string {
	body := statusAt(holder, about, "rollout."+name+"."+uid)
	if body == nil || body["subject"] != digest {
		return ""
	}
	s, _ := body["state"].(string)
	return s
}

func (n *enode) wantArgs(t *testing.T, name, args string) {
	t.Helper()
	testwait.For(t, n.name+" "+name+" runs "+args, func() bool {
		v := n.committedProgram(name)
		return v != nil && programArgs(v) == args
	})
}

func TestRolloutWavesFailureAndSkip(t *testing.T) {
	ns := meshOf(t, "laptop", "server", "pi")
	a, b, c := ns[0], ns[1], ns[2]
	for _, n := range []*enode{b, c} {
		n.acceptFrom(t, a.key())
	}
	both := keys(b, c)
	waves := [][]string{{b.key()}}

	// A Distribution that requires a Rollout waits for it.
	apply(t, a.d, rolloutDist("web", sleeperExe, []string{"v1"}, both))
	uid := a.distUID(t, "web")
	d1 := a.distDigest(t, "web")
	b.wantDist(t, "web", uid, d1, receive.DistWaitingRollout)
	c.wantDist(t, "web", uid, d1, receive.DistWaitingRollout)
	if b.committedProgram("web") != nil || c.committedProgram("web") != nil {
		t.Fatal("applied before its Rollout")
	}
	apply(t, a.d, rollout("web", d1, waves, "rollback"))
	objs, err := a.d.Objects(object.KindRollout, "web", "")
	if err != nil || len(objs) != 1 {
		t.Fatal(objs, err)
	}
	ruid := objs[0].Object.Metadata.UID
	b.wantArgs(t, "web", "v1")
	testwait.For(t, "server healthy", func() bool { return rolloutState(c, b, "web", ruid, d1) == store.RolloutHealthy })
	c.wantArgs(t, "web", "v1")
	testwait.For(t, "pi healthy", func() bool { return rolloutState(a, c, "web", ruid, d1) == store.RolloutHealthy })

	// A failing first wave: server's candidate never runs long enough, its
	// healthy.timeout fails it and onFailure rolls it back to v1; the
	// later wave never applies.
	apply(t, a.d, rolloutDist("web", crasherExe, nil, both))
	d2 := a.distDigest(t, "web")
	apply(t, a.d, rolloutWithin("web", d2, waves, "rollback", failingRunning, failingTimeout))
	testwait.For(t, "server applied v2", func() bool {
		v := b.committedProgram("web")
		return v != nil && strings.Contains(string(v.Object.Spec), "crasher")
	})
	defer func() {
		if t.Failed() {
			recs, _ := b.d.Node().Store().RolloutRecords()
			for _, r := range recs {
				t.Logf("server record %+v", *r)
			}
			p, _ := b.program("web")
			t.Logf("server web %+v", p)
		}
	}()
	testwait.For(t, "server failed v2", func() bool {
		s := rolloutState(a, b, "web", ruid, d2)
		return s == store.RolloutFailed || s == store.RolloutRolledBack
	})
	b.wantArgs(t, "web", "v1")
	// The failure says which Program was not healthy and why.
	if body := statusAt(a, b, "rollout.web."+ruid); body == nil || !strings.Contains(fmt.Sprint(body["detail"]), "healthy.timeout passed: web: ") {
		t.Fatalf("the failure does not say why: %v", body)
	}
	b.wantDist(t, "web", uid, d2, store.RolloutFailed)
	testwait.For(t, "pi's wave shut", func() bool {
		st, sub, detail := c.distState("web", uid)
		return st == receive.DistWaitingRollout && sub == d2 && strings.Contains(detail, "stopped")
	})
	c.wantArgs(t, "web", "v1")

	// onFailure halt: the failed candidate stays, the next wave stays shut.
	apply(t, a.d, rolloutDist("web", crasherExe, []string{"halt"}, both))
	d3 := a.distDigest(t, "web")
	apply(t, a.d, rolloutWithin("web", d3, waves, "halt", failingRunning, failingTimeout))
	testwait.For(t, "server failed v3", func() bool { return rolloutState(a, b, "web", ruid, d3) == store.RolloutFailed })
	b.wantArgs(t, "web", "halt")
	c.wantDist(t, "web", uid, d3, receive.DistWaitingRollout)
	c.wantArgs(t, "web", "v1")

	// Missing evidence stalls: server is gone before v4's attempt. Skipping
	// it lets the later wave go on.
	b.stop()
	apply(t, a.d, rolloutDist("web", sleeperExe, []string{"v4"}, both))
	d4 := a.distDigest(t, "web")
	apply(t, a.d, rollout("web", d4, waves, "halt"))
	testwait.For(t, "pi stalls on server's missing evidence", func() bool {
		st, sub, detail := c.distState("web", uid)
		return st == receive.DistWaitingRollout && sub == d4 && strings.Contains(detail, "waits for healthy evidence")
	})
	if _, err := a.d.Node().Engine().RolloutSkip("web", b.key()); err != nil {
		t.Fatal(err)
	}
	c.wantArgs(t, "web", "v4")
	testwait.For(t, "pi healthy on v4", func() bool { return rolloutState(a, c, "web", ruid, d4) == store.RolloutHealthy })

	// Within an attempt only paused and skip change.
	if _, err := a.d.Apply(t.Context(), "", []Manifest{rollout("web", d4, [][]string{{c.key()}}, "halt", b.key())}); err == nil {
		t.Fatal("changed the waves of a running attempt")
	}
}

// A failure in a later wave reaches the nodes of earlier waves that already
// applied the attempt: onFailure runs on every node that applied it.
func TestRolloutLaterWaveFailure(t *testing.T) {
	ns := meshOf(t, "laptop", "server", "pi")
	a, b, c := ns[0], ns[1], ns[2]
	for _, n := range []*enode{b, c} {
		n.acceptFrom(t, a.key())
	}
	both := keys(b, c)
	waves := [][]string{{b.key()}, {c.key()}}

	apply(t, a.d, rolloutDist("web", sleeperExe, []string{"v1"}, both))
	uid := a.distUID(t, "web")
	d1 := a.distDigest(t, "web")
	apply(t, a.d, rollout("web", d1, waves, "rollback"))
	objs, err := a.d.Objects(object.KindRollout, "web", "")
	if err != nil || len(objs) != 1 {
		t.Fatal(objs, err)
	}
	ruid := objs[0].Object.Metadata.UID
	b.wantArgs(t, "web", "v1")
	c.wantArgs(t, "web", "v1")
	testwait.For(t, "pi healthy", func() bool { return rolloutState(a, c, "web", ruid, d1) == store.RolloutHealthy })

	apply(t, a.d, rolloutDist("web", sleeperExe, []string{"v2"}, both))
	d2 := a.distDigest(t, "web")
	apply(t, a.d, rollout("web", d2, waves, "rollback"))
	b.wantArgs(t, "web", "v2")
	c.wantArgs(t, "web", "v2")
	// The second wave fails the attempt.
	if err := c.d.Node().Engine().DecideRollout(ruid, d2, store.RolloutFailed, "test"); err != nil {
		t.Fatal(err)
	}
	b.wantArgs(t, "web", "v1")
	c.wantArgs(t, "web", "v1")
	b.wantDist(t, "web", uid, d2, store.RolloutRolledBack)

	// Once the Rollout is gone, no one reads its Status: each node
	// retires its own instead of refreshing it forever.
	if _, err := a.d.Delete(t.Context(), "", []ObjectRef{{object.KindRollout, "web"}}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []*enode{b, c} {
		testwait.For(t, n.name+"'s Status of the deleted Rollout to be retired", func() bool {
			return statusAt(n, n, "rollout.web."+ruid) == nil
		})
	}
}

// A member that is neither in a wave nor selected by the Distribution
// cannot stop the attempt with a Status of its own.
func TestRolloutStrangerStatusIsIgnored(t *testing.T) {
	ns := meshOf(t, "laptop", "server", "pi", "stranger")
	a, b, c, s := ns[0], ns[1], ns[2], ns[3]
	for _, n := range []*enode{b, c} {
		n.acceptFrom(t, a.key())
	}
	both := keys(b, c)
	waves := [][]string{{b.key()}}

	apply(t, a.d, rolloutDist("web", sleeperExe, []string{"v1"}, both))
	d1 := a.distDigest(t, "web")
	apply(t, a.d, rollout("web", d1, waves, "rollback"))
	objs, err := a.d.Objects(object.KindRollout, "web", "")
	if err != nil || len(objs) != 1 {
		t.Fatal(objs, err)
	}
	ruid := objs[0].Object.Metadata.UID
	// An honest node's Status sweep retires a rollout Status of a Rollout
	// it did not act on. A forger keeps its forgery: so does this stranger.
	s.d.Node().Engine().SetStatusOwner("rollout", receive.StatusOwnerFunc(func(names []string) (map[string]bool, error) {
		keep := map[string]bool{}
		for _, n := range names {
			keep[n] = true
		}
		return keep, nil
	}))
	body, _ := json.Marshal(object.StatusBody{State: store.RolloutFailed, Detail: "forged", Subject: d1})
	if _, err := s.d.Node().Engine().Publish(object.Object{APIVersion: object.GroupWarren, Kind: object.KindStatus,
		Metadata: object.Metadata{Scope: s.key(), Name: "rollout.web." + ruid}, Body: body}, false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the forged Status reaches pi", func() bool { return rolloutState(c, s, "web", ruid, d1) == store.RolloutFailed })
	b.wantArgs(t, "web", "v1")
	c.wantArgs(t, "web", "v1")
	testwait.For(t, "pi healthy", func() bool { return rolloutState(a, c, "web", ruid, d1) == store.RolloutHealthy })
}

// A Distribution Status whose detail is over the bound (a long conflict list
// with a multi-byte character at the boundary) is published cut and valid,
// and once: the same result again signs nothing new.
func TestLongDistributionStatusDetailIsPublishedOnce(t *testing.T) {
	a := meshOf(t, "laptop")[0]
	res := receive.DistResult{State: "conflict", Conflicts: []string{"x", strings.Repeat("\u00e9", 3000)}}
	res.Target = receive.DistTarget{Name: "web", UID: strings.Repeat("a", 32), Digest: "sha256:" + strings.Repeat("0", 64)}
	a.d.publishDistStatus(res)
	id := object.Identity{Kind: object.KindStatus, Scope: a.d.Node().Self(), Name: distStatusName(res.Target)}
	row, v, err := a.d.Node().Store().VersionBlob(id.Key(), id.Scope)
	if err != nil {
		t.Fatalf("the Status was not published: %v", err)
	}
	var body object.StatusBody
	if err := json.Unmarshal(v.Object.Body, &body); err != nil || len(body.Detail) > object.MaxStatusDetail || !utf8.ValidString(body.Detail) {
		t.Fatalf("%v: %d bytes", err, len(body.Detail))
	}
	// The detail is cut, not dropped: it starts with what the result said.
	if body.State != "conflict" || !strings.HasPrefix(body.Detail, "conflict: x, ") || len(body.Detail) < object.MaxStatusDetail-4 {
		t.Fatalf("state %q, detail of %d bytes", body.State, len(body.Detail))
	}
	for range 3 {
		a.d.publishDistStatus(res)
	}
	again, _, err := a.d.Node().Store().VersionBlob(id.Key(), id.Scope)
	if err != nil || again.Digest != row.Digest {
		t.Fatalf("the same over-long detail was published again: %v", err)
	}
}
