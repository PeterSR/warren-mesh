package linkapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestLinkMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "link.yaml")
	s := New("tcp", "", Handlers{})
	mux := s.mux()
	openapitest.CheckRoutes(t, doc, mux.Patterns())
	openapitest.CheckExamples(t, doc)
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"PUT /v1/link/routes": {New: func() any { return &putRoutesRequest{} }, Lenient: true, Do: openapitest.Post(mux, "PUT", "/v1/link/routes")},
	})
	if n := openapitest.Int(t, doc, "PutRoutesRequest", "properties", "routes", "maxItems"); n != MaxRoutes {
		t.Errorf("routes maxItems %d in the document, %d in the code", n, MaxRoutes)
	}
	if n := openapitest.Int(t, doc, "Route", "properties", "address", "maxLength"); n != MaxAddressLen {
		t.Errorf("address maxLength %d in the document, %d in the code", n, MaxAddressLen)
	}
	if n := openapitest.Int(t, doc, "Route", "properties", "name", "maxLength"); n != MaxNameLen {
		t.Errorf("name maxLength %d in the document, %d in the code", n, MaxNameLen)
	}
}

func TestRoutesRefusals(t *testing.T) {
	mux := New("tcp", "", Handlers{}).mux()
	put := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("PUT", "/v1/link/routes", strings.NewReader(body)))
		return rec
	}
	many := `{"routes":[` + strings.Repeat(`{"address":"a"},`, MaxRoutes) + `{"address":"a"}]}`
	big := `{"routes":[{"address":"a","name":"` + strings.Repeat("n", MaxBody) + `"}]}`
	for name, c := range map[string]struct {
		body   string
		status int
		want   string
	}{
		"too many routes": {many, 400, "at most 1024 routes"},
		"too large":       {big, 413, "at most"},
		"no routes":       {`{"self":{"name":"a"}}`, 400, "routes is required"},
		"no address":      {`{"routes":[{"name":"a"}]}`, 400, "routes[0]: address is required"},
	} {
		if rec := put(c.body); rec.Code != c.status || !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("%s: %d %s, want %d with %q", name, rec.Code, rec.Body, c.status, c.want)
		}
	}
}

func TestChannelWithoutUpgradeIsRefused(t *testing.T) {
	mux := New("tcp", "", Handlers{}).mux()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/link/channels", nil))
	if rec.Code != http.StatusBadRequest || rec.Header().Get("X-Warren-Error") != "bad-request" {
		t.Fatalf("no Upgrade header: %d %s", rec.Code, rec.Body)
	}
	req := httptest.NewRequest("POST", "/v1/link/channels", nil)
	req.Header.Set("Upgrade", "warren-channel")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || rec.Header().Get("X-Warren-Error") != "no-target" {
		t.Fatalf("link down: %d %s", rec.Code, rec.Body)
	}
}
