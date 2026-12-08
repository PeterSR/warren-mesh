package peer

import (
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestObjectPeerOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "peer-objects.yaml")
	openapitest.CheckRoutes(t, doc, []string{
		"POST " + openPath, "POST " + reversePath, "POST " + leavePath, "GET " + objectsPath, "GET " + requestsPath + "{digest}", "GET " + routesPath,
		"GET " + requestsListPath, "GET " + guardsPath, "POST " + guardConfirmPath, "GET " + manageStatusPath, "GET " + manageLogsPath,
	})
	openapitest.CheckExamples(t, doc)
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"POST " + openPath:         {New: func() any { return &openRequest{} }, Lenient: true},
		"POST " + reversePath:      {New: func() any { return &reverseRequest{} }, Lenient: true},
		"POST " + leavePath:        {New: func() any { return &wireLeave{} }, Lenient: true},
		"POST " + guardConfirmPath: {New: func() any { return &GuardConfirm{} }, Lenient: true},
	})
	for _, tc := range []struct {
		schema, field, limit string
		want                 int
	}{
		{"OpenRequest", "mesh", "maxLength", maxOpenMesh},
		{"OpenRequest", "node", "maxLength", maxOpenNode},
		{"OpenRequest", "secret", "maxLength", maxOpenSecret},
		{"OpenRequest", "address", "maxLength", linkapi.MaxAddressLen},
		{"OpenRequest", "chain", "maxItems", member.MaxDepth},
		{"Admission", "chain", "maxItems", member.MaxDepth},
		{"ReverseRequest", "nonce", "minLength", minNonce},
		{"ReverseRequest", "nonce", "maxLength", maxNonce},
		{"LeaveRequest", "inventory", "maxItems", object.MaxLeaveInventory},
		{"ObjectPage", "objects", "maxItems", receive.PageObjects},
		{"SharedRoute", "address", "maxLength", linkapi.MaxAddressLen},
	} {
		if got := openapitest.Int(t, doc, tc.schema, "properties", tc.field, tc.limit); got != tc.want {
			t.Errorf("%s.%s %s = %d, want %d", tc.schema, tc.field, tc.limit, got, tc.want)
		}
	}
}
