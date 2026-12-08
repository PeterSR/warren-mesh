package apidocs_test

import (
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

// The update plugins' protocol (warren-update/2) has one operation. The
// plugin's tests check what it answers; this checks the document.
func TestUpdateProtocolDocument(t *testing.T) {
	doc := openapitest.Load(t, "update.yaml")
	openapitest.CheckExamples(t, doc)
	var ops []string
	for _, op := range doc.Ops() {
		ops = append(ops, op.Key())
	}
	if strings.Join(ops, ",") != "GET /v2/artifacts/{ref}" {
		t.Fatalf("operations %v; the plugin serves GET /v2/artifacts/{ref} only", ops)
	}
}
