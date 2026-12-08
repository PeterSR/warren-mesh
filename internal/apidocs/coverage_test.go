package apidocs_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// covered lists every document under docs/openapi with the test that holds
// the server's routes against it. A new document needs a test and a line
// here.
var covered = map[string]string{
	"admission.yaml":    "internal/admission TestAdmissionMatchesOpenAPI",
	"control.yaml":      "internal/daemon TestControlMatchesItsOpenAPIDocument",
	"dial.yaml":         "sdk/go/link and sdk/go/link/bootstrap",
	"instream.yaml":     "sdk/go/client TestInStreamMatchesItsOpenAPIDocument",
	"link.yaml":         "internal/linkapi",
	"peer-objects.yaml": "internal/peer TestObjectPeerOpenAPI",
	"peer.yaml":         "internal/svc",
	"service.yaml":      "internal/svc",
	"store.yaml":        "internal/daemon (store API)",
	"supervisor.yaml":   "internal/supapi and sdk/go/supervisor",
	"update.yaml":       "internal/apidocs TestUpdateProtocolDocument",
}

func TestEveryDocumentIsChecked(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "docs", "openapi", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no documents: %v", err)
	}
	var names []string
	for _, f := range files {
		name := filepath.Base(f)
		names = append(names, name)
		if covered[name] == "" {
			t.Errorf("docs/openapi/%s has no route test listed here", name)
		}
	}
	for name := range covered {
		if !slices.Contains(names, name) {
			t.Errorf("%s is listed but not in docs/openapi", name)
		}
	}
	readme, err := os.ReadFile(filepath.Join("..", "..", "docs", "openapi", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if !strings.Contains(string(readme), name) {
			t.Errorf("docs/openapi/README.md does not mention %s", name)
		}
	}
}
