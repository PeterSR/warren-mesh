package daemon

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func unixHTTP(path string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		},
	}, Timeout: 5 * time.Second}
}

type viewAnswer struct {
	Version string
	Reset   bool
	Objects []ObjectView
}

func storeFixture(t *testing.T, d *Daemon, kinds ...string) receive.StoreRole {
	t.Helper()
	apply(t, d,
		man(object.KindExternalProgram, "runner", map[string]any{}),
		man(object.KindStoreAccess, "runner", map[string]any{"program": "runner", "read": kinds, "write": []string{"Status"}, "children": true}))
	v, err := d.committed(object.KindStoreAccess, "runner")
	if err != nil {
		t.Fatal(err)
	}
	return receive.StoreRole{Name: "runner", UID: v.Object.Metadata.UID, Program: "runner"}
}

func TestStoreListWatchAndWrites(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	role := storeFixture(t, d, "ServiceName", "Status")
	apply(t, d, man(object.KindServiceName, "echo", map[string]any{}))
	c := unixHTTP(d.programDir("runner") + "/store.sock")
	defer c.CloseIdleConnections()
	send := func(method, path, body string, status int) []byte {
		t.Helper()
		req, _ := http.NewRequest(method, "http://warren/v1/store/"+path, strings.NewReader(body))
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != status {
			t.Fatalf("%s %s got %d: %s", method, path, resp.StatusCode, b)
		}
		return b
	}
	list := func(path string) viewAnswer {
		t.Helper()
		var view viewAnswer
		if err := json.Unmarshal(send("GET", path, "", 200), &view); err != nil {
			t.Fatal(err)
		}
		return view
	}
	view := list("objects?kind=ServiceName")
	if !view.Reset || len(view.Objects) != 1 || view.Objects[0].Object.Metadata.Name != "echo" {
		t.Fatalf("unexpected store view: %+v", view)
	}
	if got := list("objects?kind=ExternalProgram"); len(got.Objects) != 0 {
		t.Fatalf("undeclared kind leaked: %+v", got)
	}
	if got := list("objects?kind=ServiceName&since=" + view.Version); got.Reset || len(got.Objects) != 0 {
		t.Fatalf("unchanged replay: %+v", got)
	}
	send("PUT", "objects", `{"apiVersion":"warren/v1","kind":"Program","metadata":{"name":"x"},"body":{"state":"ok"}}`, 400)
	send("PUT", "objects", `{"apiVersion":"warren/v1","kind":"Status","metadata":{"name":"x.other.ready"},"body":{"state":"ok"}}`, 403)
	send("PUT", "objects", `{"apiVersion":"warren/v1","kind":"Status","metadata":{"name":"node.summary"},"body":{"state":"ok"}}`, 403)
	send("PUT", "objects", `{"apiVersion":"warren/v1","kind":"Status","metadata":{"name":"x.runner.ready"},"body":{}}`, 400)
	send("PUT", "objects", `{"apiVersion":"warren/v1","kind":"Status","metadata":{"name":"x.runner.ready"},"body":{"state":"ok"}}`, 200)
	if got := list("objects?kind=Status"); len(got.Objects) == 0 {
		t.Fatal("published Status is missing")
	}
	send("POST", "apply", `{"distribution":"unavailable"}`, 403)
	watch := make(chan *http.Response, 1)
	go func() {
		resp, _ := c.Get("http://warren/v1/store/watch?kind=ServiceName&since=" + view.Version)
		watch <- resp
	}()
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindServiceName, Name: "echo"}}); err != nil {
		t.Fatal(err)
	}
	resp := <-watch
	if resp == nil {
		t.Fatal("watch did not answer")
	}
	var reset viewAnswer
	err := json.NewDecoder(resp.Body).Decode(&reset)
	resp.Body.Close()
	if err != nil || resp.StatusCode != 200 || !reset.Reset || len(reset.Objects) != 0 {
		t.Fatalf("watch did not remove the ServiceName: %+v %v", reset, err)
	}
	// The same revoked uid is refused even by a handler already serving
	// an existing store.sock connection.
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindStoreAccess, Name: role.Name}}); err != nil {
		t.Fatal(err)
	}
	w := request(d.storeMux(context.Background(), role), "GET", "/v1/store/objects?since="+view.Version, "")
	if w.Code != 403 {
		t.Fatalf("revoked role got %d: %s", w.Code, w.Body)
	}
}

func TestStoreMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "store.yaml")
	d := start(t, tmp(t))
	mux := d.storeMux(context.Background(), receive.StoreRole{})
	openapitest.CheckRoutes(t, doc, mux.Patterns())
	openapitest.CheckExamples(t, doc)
	check := func(method, path string, v func() any) openapitest.BodyCheck {
		return openapitest.BodyCheck{New: v, Lenient: true, Do: openapitest.Post(mux, method, path)}
	}
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"PUT /v1/store/objects":         check("PUT", "/v1/store/objects", func() any { return &statusPut{} }),
		"PUT /v1/store/children/{name}": check("PUT", "/v1/store/children/{name}", func() any { return &childPut{} }),
		"POST /v1/store/apply":          check("POST", "/v1/store/apply", func() any { return &distributionApply{} }),
		"POST /v1/store/keys/derive":    check("POST", "/v1/store/keys/derive", func() any { return &deriveRequest{} }),
	})
}

func TestStoreChildrenOwnOnly(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	role := storeFixture(t, d, "Child")
	apply(t, d, man(object.KindChild, "ops", map[string]any{}))
	mux := d.storeMux(context.Background(), role)
	code := func(method, name string) int {
		return request(mux, method, "/v1/store/children/"+name, `{"spec":{}}`).Code
	}
	if c := code("PUT", "ops"); c != 403 {
		t.Fatalf("rewrote an operator Child: %d", c)
	}
	if c := code("DELETE", "ops"); c != 403 {
		t.Fatalf("deleted an operator Child: %d", c)
	}
	if c := code("PUT", "mine"); c != 200 {
		t.Fatalf("create own Child: %d", c)
	}
	if c := code("PUT", "mine"); c != 200 {
		t.Fatalf("update own Child: %d", c)
	}
	if c := code("DELETE", "mine"); c != 200 {
		t.Fatalf("delete own Child: %d", c)
	}
}
