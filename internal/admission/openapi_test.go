package admission

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestAdmissionMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "admission.yaml")
	h := NewHub()
	sock := h.sockMux(context.Background(), "ts")
	sess := h.session(&plugin{})
	openapitest.CheckRoutes(t, doc, append(sock.Patterns(), sess.Patterns()...))
	openapitest.CheckExamples(t, doc)
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"POST /v1/admission/handshake":           {New: func() any { return &handshakeRequest{} }, Lenient: true, Do: openapitest.Post(sock, "POST", "/v1/admission/handshake")},
		"POST /v1/admission/checks/{id}/verdict": {New: func() any { return &verdictRequest{} }, Lenient: true, Do: openapitest.Post(sess, "POST", "/v1/admission/checks/{id}/verdict")},
	})
	if n := openapitest.Int(t, doc, "HandshakeRequest", "properties", "versions", "maxItems"); n != maxVersions {
		t.Errorf("versions maxItems %d in the document, %d in the code", n, maxVersions)
	}
}

func TestHandshakeRefusals(t *testing.T) {
	sock := NewHub().sockMux(context.Background(), "ts")
	send := func(upgrade, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/admission/handshake", strings.NewReader(body))
		if upgrade != "" {
			req.Header.Set("Upgrade", upgrade)
		}
		rec := httptest.NewRecorder()
		sock.ServeHTTP(rec, req)
		return rec
	}
	if rec := send("h2c-warren", `{"versions":[2]}`); rec.Code != http.StatusUpgradeRequired || rec.Header().Get("X-Warren-Error") != "unsupported" {
		t.Errorf("no common version: %d %s", rec.Code, rec.Body)
	}
	if rec := send("", `{"versions":[1]}`); rec.Code != 400 || !strings.Contains(rec.Body.String(), "Upgrade: h2c-warren") {
		t.Errorf("no Upgrade header: %d %s", rec.Code, rec.Body)
	}
	if rec := send("h2c-warren", `{}`); rec.Code != 400 || !strings.Contains(rec.Body.String(), "versions is required") {
		t.Errorf("no versions: %d %s", rec.Code, rec.Body)
	}
	// An unknown field is ignored: with the fields known to be fine, the
	// request gets as far as the upgrade check.
	if rec := send("", `{"versions":[1],"features":["x"]}`); rec.Code != 400 || !strings.Contains(rec.Body.String(), "Upgrade: h2c-warren") {
		t.Errorf("unknown field: %d %s", rec.Code, rec.Body)
	}
}
