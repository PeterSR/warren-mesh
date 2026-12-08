package svc

import (
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func wantErr(t *testing.T, err error, status int, code string) {
	t.Helper()
	ue, ok := err.(*upgrade.Error)
	if !ok || ue.Status != status || ue.Code != code {
		t.Fatalf("got %v, want %d %s", err, status, code)
	}
}

func TestSpecValidate(t *testing.T) {
	good := Spec{ID: "echo", Labels: map[string]string{"app": "echo"}, Protocols: []string{"echo/1"}, Allow: rules("a@*", "*@pi", "admin@*"), Reach: rules("b@pi")}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, s := range []Spec{
		{ID: "admin"}, {ID: "Bad Name"}, {ID: ""},
		{ID: "x", Allow: rules("nope")}, {ID: "x", Reach: rules("a@")},
		{ID: "x", Inbound: "raw"}, {ID: "x", Listen: "/tmp/x"}, {ID: "x", Inbound: "weird"}, // tmp:ok "/tmp/x" is a path as data, never created
		{ID: "x", Labels: map[string]string{"a b": "c"}},
	} {
		if err := s.Validate(); err == nil {
			t.Errorf("%+v validated", s)
		}
	}
}

func TestLocalStreamEcho(t *testing.T) {
	n := single(t, "laptop")
	for _, s := range []Spec{
		{ID: "a", Reach: rules("*@*")},
		{ID: "b", Protocols: []string{"echo/1"}, Allow: rules("a@laptop")},
	} {
		if err := n.reg.Add(s); err != nil {
			t.Fatal(err)
		}
	}
	seen := make(chan inbound, 1)
	serveIn(t, n, "b", echoAll(seen))
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	c, err := openStream(n.sock("a"), "b@laptop", "echo/1")
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "hello"); got != "echo:hello" {
		t.Fatalf("got %q", got)
	}
	in := <-seen
	if in.From != "a@laptop" || in.To != "b@laptop" || in.Protocol != "echo/1" {
		t.Fatalf("inbound %+v", in)
	}
	// No protocol asked for: the target's first.
	c, err = openStream(n.sock("a"), "b@laptop", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "x"); got != "echo:x" {
		t.Fatalf("got %q", got)
	}
	if in := <-seen; in.Protocol != "echo/1" {
		t.Fatalf("default protocol %q", in.Protocol)
	}
}

func TestCrossNodeStreamHalfClose(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	if err := n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
		t.Fatal(err)
	}
	if err := n2.reg.Add(Spec{ID: "b", Protocols: []string{"echo/1", "other/1"}, Allow: rules("a@*"), Reach: rules("c@laptop")}); err != nil {
		t.Fatal(err)
	}
	seen := make(chan inbound, 1)
	serveIn(t, n2, "b", echoAll(seen))
	present(t, n2, "b")
	waitDir(t, n1, "b@server", true)
	c, err := openStream(n1.sock("a"), "b@server", "other/1")
	if err != nil {
		t.Fatal(err)
	}
	// The client half-closes; the server sees EOF, answers, and closes.
	if got := roundTrip(t, c, "hello across"); got != "echo:hello across" {
		t.Fatalf("got %q", got)
	}
	in := <-seen
	if in.From != "a@laptop" || in.Protocol != "other/1" || !strings.HasPrefix(in.To, "b@") {
		t.Fatalf("inbound %+v", in)
	}
	// Service b can also dial c through its API.
	if err := n1.reg.Add(Spec{ID: "c", Allow: rules("*@server")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n1, "c", echoAll(nil))
	present(t, n1, "c")
	waitDir(t, n2, "c@laptop", true)
	c, err = openStream(n2.sock("b"), "c@laptop", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "back"); got != "echo:back" {
		t.Fatalf("got %q", got)
	}
}

func TestRefusals(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n1.reg.Add(Spec{ID: "z"})
	n2.reg.Add(Spec{ID: "b", Protocols: []string{"echo/1"}, Allow: rules("a@*")})
	n2.reg.Add(Spec{ID: "locked"}) // default allow: only admin@server
	n2.reg.Add(Spec{ID: "noin", Protocols: []string{"x/1"}, Allow: rules("*@*")})
	serveIn(t, n2, "b", echoAll(nil))
	serveIn(t, n2, "locked", echoAll(nil))
	present(t, n2, "b")
	present(t, n2, "locked")
	present(t, n2, "noin") // presence open, but nothing on in.sock
	waitDir(t, n1, "b@server", true)
	waitDir(t, n1, "locked@server", true)
	waitDir(t, n1, "noin@server", true)

	_, err := openStream(n1.sock("z"), "b@server", "echo/1") // z is not allowed
	wantErr(t, err, 403, "refused")
	_, err = openStream(n1.sock("a"), "locked@server", "") // default allow
	wantErr(t, err, 403, "refused")
	_, err = openStream(n1.sock("a"), "b@server", "nope/9")
	wantErr(t, err, 400, "unsupported")
	_, err = openStream(n1.sock("a"), "ghost@server", "")
	wantErr(t, err, 404, "no-target")
	_, err = openStream(n1.sock("a"), "b@nowhere", "")
	wantErr(t, err, 404, "no-target")
	_, err = openStream(n1.sock("a"), "no good", "")
	wantErr(t, err, 400, "bad-request")
	_, err = openStream(n1.sock("a"), "noin@server", "x/1")
	wantErr(t, err, 502, "offline")
	// Locally too.
	n1.reg.Add(Spec{ID: "l", Protocols: []string{"p/1"}})
	_, err = openStream(n1.sock("a"), "l@laptop", "p/1")
	wantErr(t, err, 403, "refused")
}

func TestTargetDown(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n2.reg.Add(Spec{ID: "b", Allow: rules("a@*")})
	serveIn(t, n2, "b", echoAll(nil))
	h := present(t, n2, "b")
	waitDir(t, n1, "b@server", true)
	c, err := openStream(n1.sock("a"), "b@server", "")
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, c, "x")
	h.close() // presence closed: the service is down
	waitDir(t, n1, "b@server", false)
	waitDir(t, n2, "b@server", false)
	_, err = openStream(n1.sock("a"), "b@server", "")
	wantErr(t, err, 502, "offline")
	// A new presence brings it back.
	present(t, n2, "b")
	waitDir(t, n1, "b@server", true)
	c, err = openStream(n1.sock("a"), "b@server", "")
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, c, "x")
}

func TestPresenceReplaced(t *testing.T) {
	n := single(t, "laptop")
	n.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	h1 := present(t, n, "a", "one/1")
	waitDir(t, n, "a@laptop", true)
	present(t, n, "a", "two/1")
	testwait.For(t, "protocols replaced", func() bool {
		e, _ := n.reg.Lookup("a@laptop")
		return len(e.Protocols) == 1 && e.Protocols[0] == "two/1"
	})
	// The first one is answered when replaced; closing it does not take the
	// service down.
	_ = h1.c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
	var b []byte
	buf := make([]byte, 512)
	for !strings.Contains(string(b), "replaced") {
		k, err := h1.c.Read(buf)
		b = append(b, buf[:k]...)
		if err != nil {
			t.Fatalf("old presence got %q: %v", b, err)
		}
	}
	h1.close()
	time.Sleep(100 * time.Millisecond) // testwait:ok negative check: the service must stay up
	if e, _ := n.reg.Lookup("a@laptop"); !e.Up {
		t.Fatal("service went down when the old presence closed")
	}
}

func TestRawInbound(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	// An unmodified echo server on a unix socket.
	sock := filepath.Join(filepath.Dir(n2.rt), "raw.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				b, _ := io.ReadAll(c)
				c.Write(append([]byte("raw:"), b...))
				c.Close()
			}()
		}
	}()
	if err := n2.reg.Add(Spec{ID: "pup", Inbound: InboundRaw, Listen: sock, Protocols: []string{"http/1.1"}, Allow: rules("a@laptop")}); err != nil {
		t.Fatal(err)
	}
	waitDir(t, n1, "pup@server", false) // known but not running
	_, err = openStream(n1.sock("a"), "pup@server", "http/1.1")
	wantErr(t, err, 502, "offline")
	n2.reg.SetRunning("pup", true)
	waitDir(t, n1, "pup@server", true)
	c, err := openStream(n1.sock("a"), "pup@server", "http/1.1")
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "ping"); got != "raw:ping" {
		t.Fatalf("got %q", got)
	}
	n2.reg.SetRunning("pup", false)
	waitDir(t, n1, "pup@server", false)
}

func TestToSockets(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "ops", ToSockets: true, Reach: rules("b@*")})
	n1.reg.Add(Spec{ID: "plain"}) // reaches nothing
	n2.reg.Add(Spec{ID: "b", Protocols: []string{"echo/1"}, Allow: rules("ops@laptop", "warren@laptop")})
	n2.reg.Add(Spec{ID: "c", Allow: rules("*@*")})
	seen := make(chan inbound, 2)
	serveIn(t, n2, "b", echoAll(seen))
	present(t, n2, "b")
	toPath := filepath.Join(n1.dir("ops"), "to", "b@server.sock")
	testwait.For(t, "to/ socket", func() bool { _, err := os.Stat(toPath); return err == nil })
	if _, err := os.Stat(filepath.Join(n1.dir("ops"), "to", "c@server.sock")); err == nil {
		t.Fatal("to/ socket for a target outside reach")
	}
	if ents, _ := os.ReadDir(filepath.Join(n1.dir("plain"), "to")); len(ents) != 0 {
		t.Fatalf("plain has to/ sockets: %v", ents)
	}
	c, err := net.Dial("unix", toPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "via to"); got != "echo:via to" {
		t.Fatalf("got %q", got)
	}
	if in := <-seen; in.From != "ops@laptop" || in.Protocol != "echo/1" {
		t.Fatalf("inbound %+v", in)
	}
	adminPath := filepath.Join(n1.rt, "admin", "to", "b@server.sock")
	testwait.For(t, "remote operator socket", func() bool { _, err := os.Stat(adminPath); return err == nil })
	c, err = net.Dial("unix", adminPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "remote admin"); got != "echo:remote admin" {
		t.Fatalf("got %q", got)
	}
	if in := <-seen; in.From != "warren@laptop" {
		t.Fatalf("inbound %+v", in)
	}
	n1.reg.Add(Spec{ID: "mine", Protocols: []string{"echo/1"}, Allow: rules("admin@laptop")})
	seenLocal := make(chan inbound, 1)
	serveIn(t, n1, "mine", echoAll(seenLocal))
	present(t, n1, "mine")
	minePath := filepath.Join(n1.rt, "admin", "to", "mine@laptop.sock")
	testwait.For(t, "local admin socket", func() bool { _, err := os.Stat(minePath); return err == nil })
	c, err = net.Dial("unix", minePath)
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "adm"); got != "echo:adm" {
		t.Fatalf("got %q", got)
	}
	if in := <-seenLocal; in.From != "admin@laptop" {
		t.Fatalf("inbound %+v", in)
	}
	// A locked local service: the connection just closes.
	n1.reg.Add(Spec{ID: "locked"})
	lockedPath := filepath.Join(n1.rt, "admin", "to", "locked@laptop.sock")
	testwait.For(t, "admin socket", func() bool { _, err := os.Stat(lockedPath); return err == nil })
	c, _ = net.Dial("unix", lockedPath)
	_ = c.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
	if b, _ := io.ReadAll(c); len(b) != 0 {
		t.Fatalf("got %q from a refused to/ socket", b)
	}
	c.Close()
	// Sockets follow the directory: remove b, its sockets go.
	n2.reg.Remove("b")
	testwait.For(t, "to/ socket gone", func() bool { _, err := os.Stat(toPath); return err != nil })
	n1.reg.Remove("mine")
	testwait.For(t, "admin socket gone", func() bool { _, err := os.Stat(minePath); return err != nil })
}

func TestToSocketLongNameSkipped(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	long := strings.Repeat("l", 31)
	n1.reg.Add(Spec{ID: "ops", ToSockets: true, Reach: rules("*@*")})
	n2.reg.Add(Spec{ID: long})
	n2.reg.Add(Spec{ID: "ok"})
	testwait.For(t, "ok socket", func() bool {
		_, err := os.Stat(filepath.Join(n1.dir("ops"), "to", "ok@server.sock"))
		return err == nil
	})
	// Whether the long one fits depends on the temp path; if it would
	// exceed the limit it must be absent rather than broken.
	p := filepath.Join(n1.dir("ops"), "to", long+"@server.sock")
	if len(p) > 107 {
		if _, err := os.Stat(p); err == nil {
			t.Fatal("over-long to/ path was made")
		}
	}
}

func TestQuerySelectorsAndWatch(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "notes", Labels: map[string]string{"app": "notes", "env": "prod"}, Annotations: map[string]string{"note": "hi"}, Protocols: []string{"notes/2"}})
	n2.reg.Add(Spec{ID: "relay", Labels: map[string]string{"app": "notes", "env": "test"}})
	n2.reg.Add(Spec{ID: "other", Labels: map[string]string{"app": "other"}})
	present(t, n1, "notes")
	// The services arrive before server's name may resolve; wait for both.
	testwait.For(t, "three services under node names", func() bool {
		es := n1.reg.Entries()
		for _, e := range es {
			if strings.Contains(e.Address, "@ed25519:") {
				return false
			}
		}
		return len(es) == 3
	})
	type resp struct {
		Version  string  `json:"version"`
		Services []Entry `json:"services"`
	}
	q := func(path string) resp {
		var r resp
		if st := httpGetJSON(t, n1.sock("notes"), "/v1/service/query"+path, &r); st != 200 {
			t.Fatalf("%s: %d", path, st)
		}
		return r
	}
	addrs := func(r resp) string {
		var s []string
		for _, e := range r.Services {
			s = append(s, e.Address)
		}
		return strings.Join(s, ",")
	}
	if got := addrs(q("")); got != "notes@laptop,other@server,relay@server" {
		t.Fatal(got)
	}
	if got := addrs(q("?selector=app%3Dnotes")); got != "notes@laptop,relay@server" {
		t.Fatal(got)
	}
	if got := addrs(q("?selector=app+in+(notes,other),env!%3Dtest")); got != "notes@laptop,other@server" {
		t.Fatal(got)
	}
	if got := addrs(q("?selector=!env")); got != "other@server" {
		t.Fatal(got)
	}
	if got := addrs(q("?node=server&name=relay")); got != "relay@server" {
		t.Fatal(got)
	}
	r := q("?name=notes")
	e := r.Services[0]
	if !e.Up || e.Annotations["note"] != "hi" || e.Protocols[0] != "notes/2" || e.Node != "laptop" || e.Labels["env"] != "prod" {
		t.Fatalf("%+v", e)
	}
	if st := httpGetJSON(t, n1.sock("notes"), "/v1/service/query?selector=a+in", nil); st != 400 {
		t.Fatalf("bad selector: %d", st)
	}
	// self
	var self map[string]any
	httpGetJSON(t, n1.sock("notes"), "/v1/service/self", &self)
	if self["name"] != "notes" || self["node"] != "laptop" {
		t.Fatalf("self %v", self)
	}
	// watch: held until the version changes.
	base := q("?selector=app%3Dnotes").Version
	got := make(chan resp, 1)
	go func() { got <- q("?selector=app%3Dnotes&watch=1&since=" + base) }()
	select {
	case <-got:
		t.Fatal("watch answered without a change")
	case <-time.After(300 * time.Millisecond): // testwait:ok negative check: the watch must stay held
	}
	n2.reg.Add(Spec{ID: "newone", Labels: map[string]string{"app": "notes"}})
	r, _ = testwait.Recv(t, got, "the watch to wake")
	if r.Version == base {
		t.Fatal("same version")
	}
	testwait.For(t, "newone", func() bool { return strings.Contains(addrs(q("?selector=app%3Dnotes")), "newone@server") })
	// A stale since answers at once.
	if r := q("?watch=1&since=0"); len(r.Services) == 0 {
		t.Fatal("empty")
	}
}

func TestServicesDisappearWhenNodeStops(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n2.reg.Add(Spec{ID: "b"})
	testwait.For(t, "b@server", func() bool { _, ok := n1.reg.Lookup("b@server"); return ok })
	n2.cancel()
	testwait.For(t, "b@server gone", func() bool { _, ok := n1.reg.Lookup("b@server"); return !ok })
}

func TestLocalSocketLimit(t *testing.T) {
	n := single(t, "laptop")
	n.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop"), Reach: rules("*@*")})
	// The service holds each stream until its client half-closes.
	serveIn(t, n, "b", func(in inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) })
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	var open []net.Conn
	for i := 0; i < MaxStreamsPerLocal; i++ {
		c, err := openStream(n.sock("a"), "b@laptop", "")
		if err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
		open = append(open, c)
	}
	_, err := openStream(n.sock("a"), "b@laptop", "")
	wantErr(t, err, 429, "busy")
	open[0].Close()
	testwait.For(t, "a slot", func() bool {
		c, err := openStream(n.sock("a"), "b@laptop", "")
		if err == nil {
			c.Close()
		}
		return err == nil
	})
	for _, c := range open {
		c.Close()
	}
}

func TestUnknownEndpointAndBadStreamRequest(t *testing.T) {
	n := single(t, "laptop")
	n.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	if st := httpGetJSON(t, n.sock("a"), "/v1/service/nope", nil); st != 404 {
		t.Fatal(st)
	}
	c, _ := net.Dial("unix", n.sock("a"))
	defer c.Close()
	req, _ := http.NewRequest("POST", "http://w/v1/service/streams", nil)
	req.Write(c)
	resp, err := http.ReadResponse(bufioReader(c), req)
	if err != nil || resp.StatusCode != 400 {
		t.Fatalf("%v %v", resp, err)
	}
}

func TestDownAfterFailedDial(t *testing.T) {
	n := single(t, "laptop")
	n.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop"), Reach: rules("*@*")})
	// b is present but nothing listens on its in.sock.
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	_, err := openStream(n.sock("a"), "b@laptop", "")
	wantErr(t, err, 502, "offline")
	waitDir(t, n, "b@laptop", false)
	var q struct{ Services []Entry }
	httpGetJSON(t, n.sock("a"), "/v1/service/query?name=b", &q)
	if len(q.Services) != 1 || q.Services[0].Up {
		t.Fatalf("query %+v", q.Services)
	}
	// A dial that works brings it back.
	serveIn(t, n, "b", echoAll(nil))
	c, err := openStream(n.sock("a"), "b@laptop", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := roundTrip(t, c, "x"); got != "echo:x" {
		t.Fatalf("got %q", got)
	}
	waitDir(t, n, "b@laptop", true)
}

func TestDownClearedByNewPresence(t *testing.T) {
	n := single(t, "laptop")
	n.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop"), Reach: rules("*@*")})
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	_, err := openStream(n.sock("a"), "b@laptop", "")
	wantErr(t, err, 502, "offline")
	waitDir(t, n, "b@laptop", false)
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
}

func TestVersionCarriesBootEpoch(t *testing.T) {
	n1 := single(t, "laptop")
	n2 := single(t, "server")
	n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n2.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	var q1, q2 struct{ Version string }
	httpGetJSON(t, n1.sock("a"), "/v1/service/query", &q1)
	httpGetJSON(t, n2.sock("a"), "/v1/service/query", &q2)
	if q1.Version == "" || q1.Version == q2.Version || !strings.Contains(q1.Version, "-") {
		t.Fatalf("versions %q %q", q1.Version, q2.Version)
	}
	// A watch with a version from another boot answers at once.
	start := time.Now()
	var q struct{ Version string }
	httpGetJSON(t, n1.sock("a"), "/v1/service/query?watch=1&since="+q2.Version, &q)
	if time.Since(start) > 5*time.Second || q.Version != q1.Version {
		t.Fatalf("watch with a foreign version took %v, got %q", time.Since(start), q.Version)
	}
}

func TestDirectionsHaveSeparateSlots(t *testing.T) {
	n := single(t, "laptop")
	n.reg.Add(Spec{ID: "a", Allow: rules("b@laptop"), Reach: rules("*@*")})
	n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop"), Reach: rules("*@*")})
	hold := func(in inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) }
	serveIn(t, n, "a", hold)
	serveIn(t, n, "b", hold)
	present(t, n, "a")
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	waitDir(t, n, "a@laptop", true)
	var open []net.Conn
	for i := 0; i < MaxStreamsPerLocal; i++ {
		c, err := openStream(n.sock("a"), "b@laptop", "")
		if err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
		open = append(open, c)
	}
	// a's outbound and b's inbound are full; b opening to a is another direction.
	c, err := openStream(n.sock("b"), "a@laptop", "")
	if err != nil {
		t.Fatalf("reverse direction: %v", err)
	}
	c.Close()
	for _, c := range open {
		c.Close()
	}
}

func TestStreamIDAcrossNodes(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	n2.reg.Add(Spec{ID: "b", Allow: rules("a@laptop"), Reach: rules("*@*")})
	seen := make(chan inbound, 1)
	serveIn(t, n2, "b", echoAll(seen))
	present(t, n2, "b")
	waitDir(t, n1, "b@server", true)
	c, err := openStream(n1.sock("a"), "b@server", "")
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, c, "x")
	in := <-seen
	if !validStreamID(in.ID) {
		t.Fatalf("stream id %q", in.ID)
	}
}

func TestRawListenReplacedIsRefused(t *testing.T) {
	n1, n2 := pair(t, "laptop", "server")
	n1.reg.Add(Spec{ID: "a", Reach: rules("*@*")})
	dir := filepath.Dir(n2.rt)
	real := filepath.Join(dir, "real.sock")
	ln, err := net.Listen("unix", real)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	listen := filepath.Join(dir, "raw2.sock")
	if err := os.Symlink(real, listen); err != nil {
		t.Fatal(err)
	}
	if err := n2.reg.Add(Spec{ID: "pup", Inbound: InboundRaw, Listen: listen, Allow: rules("a@laptop")}); err != nil {
		t.Fatal(err)
	}
	n2.reg.SetRunning("pup", true)
	waitDir(t, n1, "pup@server", true)
	_, err = openStream(n1.sock("a"), "pup@server", "")
	wantErr(t, err, 502, "offline")
	// A plain file is no socket either.
	os.Remove(listen)
	if err := os.WriteFile(listen, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = openStream(n1.sock("a"), "pup@server", "")
	wantErr(t, err, 502, "offline")
}

func TestWarrenNameReserved(t *testing.T) {
	n := single(t, "laptop")
	for _, name := range []string{"warren", "admin"} {
		if err := n.reg.Add(Spec{ID: name}); err == nil {
			t.Fatalf("a Service named %s was accepted", name)
		}
	}
	if err := n.reg.Add(Spec{ID: "caller", Reach: rules("echo@laptop")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.Add(Spec{ID: "echo", Allow: rules("warren@laptop")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n, "echo", echoAll(nil))
	present(t, n, "echo")
	waitDir(t, n, "echo@laptop", true)
	c, err := openStream(n.sock("caller"), "echo@laptop", "")
	if c != nil {
		c.Close()
	}
	wantErr(t, err, 403, "refused")
	n.reg.mu.Lock()
	n.reg.remote["somekey"] = &remoteDir{services: []peerEntry{{Name: "warren"}, {Name: "admin"}, {Name: "ok"}}}
	n.reg.mu.Unlock()
	for _, e := range n.reg.Entries() {
		if e.Name == "warren" || e.Name == "admin" {
			t.Fatalf("a remote directory entry named %s was listed", e.Name)
		}
	}
}
