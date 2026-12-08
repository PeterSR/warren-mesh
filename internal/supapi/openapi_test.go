package supapi

import (
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestSupervisorMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "supervisor.yaml")
	routes := map[string]bool{}
	for _, pattern := range New(Config{}).routes().Patterns() {
		routes[pattern] = true
	}
	for _, op := range doc.Ops() {
		// Each operation names the socket it is served on; the other
		// side's test (sdk/go/supervisor) covers lifecycle.sock.
		if s := op.Item["x-warren-socket"]; s != "supervisor.sock" && s != "lifecycle.sock" {
			t.Errorf("%s names no socket (x-warren-socket)", op.Key())
		}
		if op.Item["x-warren-socket"] != "supervisor.sock" {
			continue
		}
		if !routes[op.Key()] {
			t.Errorf("missing route %s", op.Key())
		}
		delete(routes, op.Key())
	}
	for route := range routes {
		if strings.Contains(route, "/v1/supervisor/") {
			t.Errorf("undocumented route %s", route)
		}
	}
	openapitest.CheckExamples(t, doc)
}
