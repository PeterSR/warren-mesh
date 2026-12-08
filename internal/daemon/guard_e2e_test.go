//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"io"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// End to end: the lockout guard, remote operations on a dial-only node,
// and the remote reads.

func (n *enode) grant(t *testing.T, listen bool, rules ...map[string]any) {
	t.Helper()
	accept := []any{}
	for _, r := range rules {
		accept = append(accept, r)
	}
	apply(t, n.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": accept, "listen": listen}))
}

func adminRule(keys ...string) map[string]any {
	return map[string]any{"name": "admin", "kinds": []string{"*"}, "from": map[string]any{"keys": keys}}
}

func (n *enode) up(other *enode) bool {
	return slices.Contains(n.d.Node().PeersUp(), other.key())
}

// A remote change to a Link that never comes up is rolled back by the
// guard, and the node becomes reachable again.
func TestGuardRestoresBadLink(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.grant(t, true, adminRule(a.key()))
	gen := b.lastGen()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	res, err := a.d.Apply(ctx, "server", []Manifest{
		man(object.KindExternalProgram, "nolink", map[string]any{}),
		man(object.KindLink, "tcp", map[string]any{"program": "nolink"}),
	})
	if err == nil || !strings.Contains(err.Error(), "rolled the change back") || len(res) != 2 ||
		res[0].Outcome != store.OutcomeCommitted || res[1].Outcome != store.OutcomeCommitted || res[1].Guard != store.GuardRolledBack {
		t.Fatalf("apply: %+v %v", res, err)
	}
	v, err := b.d.committed(object.KindLink, "tcp")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct{ Program string }
	_ = json.Unmarshal(v.Object.Spec, &spec)
	if spec.Program != "tcp" || b.lastGen() <= gen {
		t.Fatalf("the Link was not restored: %s", v.Object.Spec)
	}
	testwait.For(t, "the nodes reach each other again", func() bool { return a.up(b) && b.up(a) })
	var body map[string]any
	testwait.For(t, "the guard's rolled-back status reaches the principal", func() bool {
		body = statusAt(a, b, receive.GuardStatusName)
		return body != nil && body["state"] == store.GuardRolledBack
	})
	if st := b.d.Status(); len(st.Guards) != 0 {
		t.Fatalf("open guards after rollback: %+v", st.Guards)
	}
}

// apply, stop, start and delete --node against a dial-only node, a stale
// base, and a guarded change confirmed over the reverse pipe.
func TestRemoteChangesOnDialOnlyNode(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.grant(t, false, adminRule(a.key()))
	// laptop dialled server while server listened. server now closes that
	// session at once, but laptop holds its end until the close reaches it,
	// and a request laptop sends over it in the meantime is cut off. So wait
	// until the only session between the two is the one server dialled.
	testwait.For(t, "only the dial-only node's own session", func() bool {
		return a.up(b) && slices.Contains(a.d.Node().Peer().InboundKeys(), b.key()) &&
			!slices.Contains(a.d.Node().Peer().OutboundKeys(), b.key()) && len(b.d.Node().Peer().InboundKeys()) == 0
	})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	res, err := a.d.Apply(ctx, "server", []Manifest{prog("job", sleeperExe, "one")})
	if err != nil || len(res) != 1 || res[0].Outcome != store.OutcomeCommitted || res[0].Guard != "" {
		t.Fatalf("apply --node: %+v %v", res, err)
	}
	b.wantState("job", "running")
	if _, err := a.d.SetEnabled(ctx, "server", "job", false); err != nil {
		t.Fatal(err)
	}
	b.wantState("job", "stopped")
	if _, err := a.d.SetEnabled(ctx, "server", "job", true); err != nil {
		t.Fatal(err)
	}
	b.wantState("job", "running")

	// A request based on a version the target has since replaced.
	id := object.Identity{Kind: object.KindProgram, Scope: b.key(), Name: "job"}
	var seen *object.Version
	testwait.For(t, "laptop holds server's job", func() bool {
		row, err := a.d.Node().Store().Version(id.Key(), b.key())
		if err != nil {
			return false
		}
		seen, err = a.d.Node().Store().Blob(row.Digest)
		want, cerr := b.d.committedDigest(object.KindProgram, "job")
		return err == nil && cerr == nil && seen.Digest.String() == want
	})
	apply(t, b.d, prog("job", sleeperExe, "local"))
	o := seen.Object
	o.Spec, _ = json.Marshal(map[string]any{"path": sleeperExe, "args": []string{"remote"}})
	request, err := a.d.Node().Engine().SubmitRequest(o, false, receive.RequestBase{Digest: seen.Digest.String(),
		UID: seen.Object.Metadata.UID, Created: seen.Object.Metadata.Created, Version: seen})
	if err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "stale-base", func() bool {
		r, err := a.d.Node().Peer().RequestOutcome(ctx, b.key(), request.Digest.String())
		return err == nil && r.Outcome == store.OutcomeStaleBase
	})

	// A guarded change: committed, confirmed by laptop's Warren over the
	// reverse pipe of server's own dial after server closed it at ready.
	res, err = a.d.Apply(ctx, "server", []Manifest{man(object.KindNodePolicy, object.FixedName, map[string]any{
		"accept": []any{adminRule(a.key()), map[string]any{"name": "viewer", "kinds": []string{"status"}, "from": map[string]any{"keys": []string{a.key()}}}},
		"listen": false})})
	if err != nil || len(res) != 1 || res[0].Outcome != store.OutcomeCommitted || res[0].Guard != store.GuardConfirmed {
		t.Fatalf("guarded apply --node: %+v %v", res, err)
	}
	if v, _ := b.d.committed(object.KindNodePolicy, object.FixedName); v == nil || !strings.Contains(string(v.Object.Spec), "viewer") {
		t.Fatal("the confirmed policy is not committed")
	}

	res, err = a.d.deleteObjects(ctx, "server", []ObjectRef{{Kind: object.KindProgram, Name: "job"}}, false)
	if err != nil || len(res) != 1 || res[0].Outcome != store.OutcomeCommitted {
		t.Fatalf("delete --node: %+v %v", res, err)
	}
	testwait.For(t, "job gone", func() bool { _, ok := b.program("job"); return !ok })

	// The remote reads: status with its grant; logs without one is refused.
	body, err := a.d.Node().Peer().Manage(ctx, b.key(), "status", nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(body)
	body.Close()
	var st Status
	if err := json.Unmarshal(raw, &st); err != nil || st.Key != b.key() {
		t.Fatalf("remote status: %s %v", raw, err)
	}
	if _, err := a.d.Node().Peer().Manage(ctx, b.key(), "logs", url.Values{"tail": {"5"}}); err != nil {
		t.Fatalf("admin `*` includes logs: %v", err)
	}
}

// A follow stream of the remote logs ends when the grant goes; status
// without a grant is refused.
func TestRemoteLogsFollowEndsWithGrant(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.grant(t, true, map[string]any{"name": "viewer", "kinds": []string{"logs"}, "from": map[string]any{"keys": []string{a.key()}}})
	apply(t, b.d, prog("job", sleeperExe))
	b.wantState("job", "running")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := a.d.Node().Peer().Manage(ctx, b.key(), "status", nil); !upgrade.IsCode(err, "not-granted") {
		t.Fatalf("status without a grant: %v", err)
	}
	body, err := a.d.Node().Peer().Manage(ctx, b.key(), "logs", url.Values{"follow": {"true"}})
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, body)
		ended <- err
	}()
	select {
	case <-ended:
		t.Fatal("the follow stream ended on its own")
	case <-time.After(500 * time.Millisecond): // testwait:ok negative check, the stream must stay open before the grant goes
	}
	b.grant(t, true)
	testwait.Recv(t, ended, "the follow stream to end once its grant went")
	body.Close()
	if _, err := a.d.Node().Peer().Manage(ctx, b.key(), "logs", nil); !upgrade.IsCode(err, "not-granted") {
		t.Fatalf("logs after the grant went: %v", err)
	}
}

// Each remote read needs its own grant, answered by the real handler: `logs`
// does not give `status`, `status` does not give `logs`, `*` gives both, and
// nothing else can be read remotely.
func TestManageReadsNeedTheirGrant(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rule := func(kind string) map[string]any {
		return map[string]any{"name": "r", "kinds": []string{kind}, "from": map[string]any{"keys": []string{a.key()}}}
	}
	read := func(what string) error {
		body, err := a.d.Node().Peer().Manage(ctx, b.key(), what, url.Values{"tail": {"1"}})
		if err == nil {
			_, _ = io.Copy(io.Discard, body)
			body.Close()
		}
		return err
	}
	b.grant(t, true, rule("logs"))
	if err := read("logs"); err != nil {
		t.Fatalf("logs with the logs grant: %v", err)
	}
	if err := read("status"); !upgrade.IsCode(err, "not-granted") {
		t.Fatalf("status with only the logs grant: %v", err)
	}
	b.grant(t, true, rule("status"))
	if err := read("status"); err != nil {
		t.Fatalf("status with the status grant: %v", err)
	}
	if err := read("logs"); !upgrade.IsCode(err, "not-granted") {
		t.Fatalf("logs with only the status grant: %v", err)
	}
	b.grant(t, true, adminRule(a.key()))
	if err := read("status"); err != nil {
		t.Fatalf("status with `*`: %v", err)
	}
	if err := read("exec"); err == nil {
		t.Fatal("a remote read other than logs and status")
	}
	b.grant(t, true)
	if err := read("status"); !upgrade.IsCode(err, "not-granted") {
		t.Fatalf("status without a grant: %v", err)
	}
}

// A caller can hold only a few remote log follows open at once.
func TestRemoteLogFollowsAreCapped(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.grant(t, true, adminRule(a.key()))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var bodies []io.ReadCloser
	defer func() {
		for _, body := range bodies {
			body.Close()
		}
	}()
	for i := 0; i < maxFollowStreams; i++ {
		body, err := a.d.Node().Peer().Manage(ctx, b.key(), "logs", url.Values{"follow": {"true"}})
		if err != nil {
			t.Fatalf("follow %d: %v", i, err)
		}
		bodies = append(bodies, body)
	}
	if _, err := a.d.Node().Peer().Manage(ctx, b.key(), "logs", url.Values{"follow": {"true"}}); !upgrade.IsCode(err, "too-many-follows") {
		t.Fatalf("one follow too many: %v", err)
	}
	// A plain read is not a follow.
	if body, err := a.d.Node().Peer().Manage(ctx, b.key(), "logs", url.Values{"tail": {"1"}}); err != nil {
		t.Fatalf("a read beside the follows: %v", err)
	} else {
		body.Close()
	}
}
