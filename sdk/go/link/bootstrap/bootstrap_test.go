package bootstrap

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

type fakeNetwork struct {
	t    *testing.T
	runs int
}

func (f *fakeNetwork) Probe(context.Context, string) (string, error) { return "linux/amd64", nil }
func (f *fakeNetwork) Run(_ context.Context, r Run, dir string, stdin io.Reader, out io.Writer) error {
	f.runs++
	if _, err := os.Lstat(filepath.Join(dir, r.StdinFile)); !os.IsNotExist(err) {
		f.t.Error("stdin file was written to staging")
	}
	secret, err := io.ReadAll(stdin)
	if err != nil || string(secret) != "secret fixture" {
		f.t.Error("private input did not reach command")
	}
	file, err := os.ReadFile(filepath.Join(dir, r.Command[0]))
	if err != nil || string(file) != "program fixture" {
		f.t.Error("verified program missing from staging")
	}
	_, err = io.WriteString(out, "visible output")
	return err
}

func TestBootstrapMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "dial.yaml")
	network := &fakeNetwork{t: t}
	handler := Handler(network)
	openapitest.CheckExamples(t, doc)
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"POST /v1/bootstrap/probe": {New: func() any { return &Probe{} }, Lenient: true, Do: openapitest.Post(handler, http.MethodPost, ProbePath)},
	})
	run := Run{Target: "user@server", Command: []string{"warren", "node", "install"}, StdinFile: "invite"}
	src := map[string]Source{"warren": {Data: []byte("program fixture")}, "invite": {Data: []byte("secret fixture")}}
	for _, name := range []string{"warren", "invite"} {
		digest, _ := fsutil.SHA256Reader(bytes.NewReader(src[name].Data))
		mode := int64(0600)
		if name == "warren" {
			mode = 0700
		}
		run.Files = append(run.Files, File{Path: name, SHA256: digest, Mode: mode})
	}
	request := func(run Run, alter func(*tar.Writer)) *http.Response {
		t.Helper()
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		if alter == nil {
			if err := write(form, run, src); err != nil {
				t.Fatal(err)
			}
		} else {
			p, err := form.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="request"`}, "Content-Type": {"application/json"}})
			if err != nil {
				t.Fatal(err)
			}
			if err := json.NewEncoder(p).Encode(run); err != nil {
				t.Fatal(err)
			}
			p, err = form.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="archive"`}, "Content-Type": {"application/x-tar"}})
			if err != nil {
				t.Fatal(err)
			}
			tw := tar.NewWriter(p)
			alter(tw)
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			if err := form.Close(); err != nil {
				t.Fatal(err)
			}
		}
		r := httptest.NewRequest(http.MethodPost, RunPath, &body)
		r.Header.Set("Content-Type", form.FormDataContentType())
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		return rec.Result()
	}
	res := request(run, nil)
	b, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil || res.StatusCode != 200 || string(b) != "visible output" || res.Trailer.Get(ExitHeader) != "ok" {
		t.Fatalf("unexpected run response: %s %v %v", b, err, res.Trailer)
	}
	for _, tc := range []struct {
		name    string
		entries []string
		data    string
	}{
		{"path escape", []string{"../warren"}, "program fixture"},
		{"unknown file", []string{"outside"}, "program fixture"},
		{"duplicate file", []string{"warren", "warren"}, "program fixture"},
		{"incorrect hash", []string{"warren"}, "wrong program"},
		{"missing file", []string{"warren"}, "program fixture"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := request(run, func(tw *tar.Writer) {
				for _, name := range tc.entries {
					if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0700, Size: int64(len(tc.data)), Typeflag: tar.TypeReg}); err != nil {
						t.Fatal(err)
					}
					if _, err := fmt.Fprint(tw, tc.data); err != nil {
						t.Fatal(err)
					}
				}
			})
			defer res.Body.Close()
			b, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != 400 || strings.Contains(string(b), "secret fixture") || network.runs != 1 {
				t.Fatalf("invalid upload reached network: status %d, runs %d", res.StatusCode, network.runs)
			}
		})
	}
}

func TestRunValidateRejectsControlArgs(t *testing.T) {
	sum := strings.Repeat("a", 64)
	run := func(arg string) error {
		r := Run{Target: "user@host", Files: []File{{Path: "warren", SHA256: sum, Mode: 0700}},
			Command: []string{"warren", "node", "install", arg}}
		return r.Validate()
	}
	if err := run("--mesh=plain-ascii_1./x"); err != nil {
		t.Fatalf("plain argument refused: %v", err)
	}
	for _, bad := range []string{"it’s", "a‘b", "a‚b", "a‛b", "café", "a\x07b", "a\x1bb", "a\x7fb", "a\tb", "a\x00b", "a\nb"} {
		if run(bad) == nil {
			t.Fatalf("argument %q accepted", bad)
		}
	}
}

type probeNetwork struct {
	fakeNetwork
	err error
}

func (p *probeNetwork) Probe(context.Context, string) (string, error) { return "", p.err }

// A target the link refuses reaches the user with the link's reason; any
// other probe failure is answered without its text, which can carry local
// paths or the remote's output.
func TestProbeTargetShowsARefusal(t *testing.T) {
	for _, tc := range []struct {
		err        error
		want, hide string
	}{
		{&TargetError{Reason: "needs user@host"}, "bad-target: needs user@host", ""},
		{fmt.Errorf("ssh: /home/someone/.ssh/id_x: no such file"), "probe-failed", "id_x"},
	} {
		srv := httptest.NewServer(Handler(&probeNetwork{err: tc.err}))
		addr := strings.TrimPrefix(srv.URL, "http://")
		client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		}}}
		_, err := ProbeTarget(context.Background(), client, "alice@server")
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("probe with %v: %v, want it to name %q", tc.err, err, tc.want)
		}
		if tc.hide != "" && strings.Contains(err.Error(), tc.hide) {
			t.Errorf("probe error %v shows %q", err, tc.hide)
		}
	}
}
