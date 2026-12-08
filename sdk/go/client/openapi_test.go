package client

import (
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/openapitest"
)

// Listen serves the inbound stream protocol of in.sock.
func TestInStreamMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "instream.yaml")
	openapitest.CheckRoutes(t, doc, []string{streamPattern})
	openapitest.CheckExamples(t, doc)
}
