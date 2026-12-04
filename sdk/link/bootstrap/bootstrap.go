// Package bootstrap is the optional bootstrap protocol of the link contract
// (docs/link-api.md, docs/openapi/dial.yaml): a link plugin that advertises
// the `bootstrap` capability serves POST /v1/bootstrap/probe and
// /v1/bootstrap/run on its dial.sock (Handler, with a Network that knows how
// to reach a target), and `warren burrow` calls them (NewClient,
// ProbeTarget, Send). Uploaded files are hash-checked and bounded before a
// Network sees them.
package bootstrap

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/textproto"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/store"
)

const (
	// Capability is what a link reports with its routes when it serves the
	// bootstrap protocol on dial.sock.
	Capability = "bootstrap"
	// ProbePath and RunPath are the protocol's two routes on dial.sock.
	ProbePath = "/v1/bootstrap/probe"
	RunPath   = "/v1/bootstrap/run"
	// MaxFiles and MaxBytes bound one run's upload.
	MaxFiles       = 256
	MaxBytes int64 = 1 << 30
	// maxMetadata bounds the run's JSON part.
	maxMetadata = 128 << 10
	// MaxStdin bounds the file a run feeds to the command's stdin.
	MaxStdin = 64 << 10
	// ExitHeader is the trailer that carries the command's outcome, `ok` or
	// `failed`, after its output.
	ExitHeader = "X-Warren-Bootstrap-Exit"
)

var (
	platform = regexp.MustCompile(`^[a-z0-9_]+/[a-z0-9_]+$`)
	filename = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,99}$`)
)

// Probe asks which platform a target is (os/arch).
type Probe struct {
	Target string `json:"target"`
}

// Platform is the answer to a probe, such as linux/amd64.
type Platform struct {
	Platform string `json:"platform"`
}

// File is one uploaded file: a flat portable name, its hex SHA-256 and its
// mode, 0600 or 0700.
type File struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Mode   int64  `json:"mode"`
}

// Run uploads files to a target and runs Command there, Command[0] being
// one of the uploaded files (mode 0700), with StdinFile, when given, as its
// standard input. Secrets travel as files, never as arguments.
type Run struct {
	Target    string   `json:"target"`
	Files     []File   `json:"files"`
	Command   []string `json:"command"`
	StdinFile string   `json:"stdinFile,omitempty"`
}

// Validate checks the target.
func (p *Probe) Validate() error {
	if len(p.Target) == 0 || len(p.Target) > 512 || strings.ContainsAny(p.Target, "\x00\r\n") {
		return errors.New("invalid bootstrap target")
	}
	return nil
}

// Validate checks the target, the files (names, hashes, modes, no
// duplicates), that the command and stdin file name uploaded files, and
// that every argument is printable ASCII.
func (r *Run) Validate() error {
	if err := (&Probe{r.Target}).Validate(); err != nil {
		return err
	}
	if len(r.Files) == 0 || len(r.Files) > MaxFiles || len(r.Command) == 0 || len(r.Command) > 128 {
		return errors.New("invalid bootstrap file or command count")
	}
	seen := make(map[string]int64, len(r.Files))
	for _, f := range r.Files {
		if !filename.MatchString(f.Path) || seen[f.Path] != 0 ||
			(f.Mode != 0600 && f.Mode != 0700) {
			return errors.New("invalid or duplicate bootstrap file")
		}
		if _, err := store.ParseRef("sha256:" + f.SHA256); err != nil {
			return errors.New("invalid bootstrap hash")
		}
		// Flat lower-case names are unambiguous on every supported
		// filesystem; device names and a trailing dot are not.
		if err := fsutil.PortableName(f.Path); err != nil {
			return fmt.Errorf("bootstrap file: %w", err)
		}
		seen[f.Path] = f.Mode
	}
	if seen[r.Command[0]] != 0700 || (r.StdinFile != "" && (seen[r.StdinFile] == 0 || r.StdinFile == r.Command[0])) {
		return errors.New("command and stdinFile must name uploaded files")
	}
	for _, arg := range r.Command {
		// Printable ASCII only: a remote shell may treat other characters
		// (for example the curly single quotes PowerShell ends a string
		// with) as syntax.
		if len(arg) > 4096 || strings.ContainsFunc(arg, func(r rune) bool { return r < 0x20 || r > 0x7e }) {
			return errors.New("invalid bootstrap argument")
		}
	}
	return nil
}

// Network runs a verified set of files on a target. dir contains only the
// bounded, hash-checked files in Run. It is never a command working directory
// on the link host.
type Network interface {
	Probe(context.Context, string) (string, error)
	Run(context.Context, Run, string, io.Reader, io.Writer) error
}

// TargetError is a Network's refusal of a target it will not reach, such as
// one in the wrong form. Handler answers it as 400 bad-target with Reason as
// the detail, so the user sees why; any other error is answered without
// its text and logged by the plugin.
type TargetError struct{ Reason string }

func (e *TargetError) Error() string { return e.Reason }

// Handler serves the protocol on dial.sock for a link plugin: it checks
// every request and upload, writes the files to a private directory and
// hands them to network.
func Handler(network Network) http.Handler {
	mux := upgrade.NewMux()
	mux.HandleFunc("POST "+ProbePath, func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Now().Add(10 * time.Second))
		var req Probe
		if err := upgrade.ReadJSONLenient(r, 4096, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		_ = rc.SetReadDeadline(time.Time{})
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		p, err := network.Probe(ctx, req.Target)
		var refused *TargetError
		if errors.As(err, &refused) {
			upgrade.WriteError(w, 400, "bad-target", refused.Reason)
			return
		}
		if err != nil || !platform.MatchString(p) {
			// The cause can name local paths or carry the remote's
			// output, so it goes to this plugin's log, not the answer.
			slog.Warn("bootstrap probe failed", "target", req.Target, "platform", p, "err", err)
			upgrade.WriteError(w, 502, "probe-failed", "bootstrap platform probe failed; see the link's log")
			return
		}
		upgrade.WriteJSON(w, 200, Platform{p})
	})
	mux.HandleFunc("POST "+RunPath, func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Now().Add(5 * time.Minute))
		r.Body = http.MaxBytesReader(w, r.Body, MaxBytes+maxMetadata+(1<<20))
		req, dir, stdin, err := unpack(r)
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				upgrade.WriteError(w, 413, "too-large", "bootstrap upload exceeds size limit")
				return
			}
			upgrade.WriteError(w, 400, "bad-request", err.Error())
			return
		}
		_ = rc.SetReadDeadline(time.Time{})
		defer os.RemoveAll(dir)
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
		defer cancel()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Trailer", ExitHeader)
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		if err := network.Run(ctx, req, dir, stdin, stream{w}); err != nil {
			slog.Warn("bootstrap run failed", "target", req.Target, "err", err)
			w.Header().Set(ExitHeader, "failed")
			return
		}
		w.Header().Set(ExitHeader, "ok")
	})
	return mux
}

type stream struct{ w http.ResponseWriter }

func (s stream) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	if err == nil {
		err = http.NewResponseController(s.w).Flush()
	}
	return n, err
}

func part(m *multipart.Reader, name, contentType string) (*multipart.Part, error) {
	p, err := m.NextPart()
	if err != nil {
		return nil, err
	}
	if p.FormName() != name || p.Header.Get("Content-Type") != contentType {
		return nil, fmt.Errorf("expected bootstrap %s part", name)
	}
	return p, nil
}

func unpack(r *http.Request) (Run, string, io.Reader, error) {
	var req Run
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "multipart/form-data" || params["boundary"] == "" {
		return req, "", nil, errors.New("want multipart/form-data")
	}
	m := multipart.NewReader(r.Body, params["boundary"])
	p, err := part(m, "request", "application/json")
	if err != nil {
		return req, "", nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(p, maxMetadata+1))
	if err != nil || len(raw) > maxMetadata || json.Unmarshal(raw, &req) != nil {
		return req, "", nil, errors.New("invalid bootstrap metadata")
	}
	if err := req.Validate(); err != nil {
		return req, "", nil, err
	}
	p, err = part(m, "archive", "application/x-tar")
	if err != nil {
		return req, "", nil, err
	}
	dir, err := os.MkdirTemp("", "warren-bootstrap-")
	if err != nil {
		return req, "", nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.RemoveAll(dir)
		}
	}()
	tr := tar.NewReader(p)
	files := make(map[string]File, len(req.Files))
	for _, f := range req.Files {
		files[f.Path] = f
	}
	left := MaxBytes
	var stdin io.Reader
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				return req, "", nil, err
			}
			return req, "", nil, errors.New("invalid bootstrap tar")
		}
		f, found := files[hdr.Name]
		if !found || hdr.Typeflag != tar.TypeReg || hdr.Size < 0 || hdr.Size > left || hdr.Mode != f.Mode {
			return req, "", nil, errors.New("unexpected bootstrap tar entry")
		}
		left -= hdr.Size
		delete(files, hdr.Name)
		if f.Path == req.StdinFile {
			if hdr.Size > MaxStdin {
				return req, "", nil, errors.New("bootstrap stdin file exceeds size limit")
			}
			raw, err := io.ReadAll(tr)
			if err != nil {
				return req, "", nil, errors.New("invalid bootstrap stdin file")
			}
			hash, _ := fsutil.SHA256Reader(bytes.NewReader(raw))
			if hash != f.SHA256 {
				return req, "", nil, errors.New("bootstrap file hash mismatch")
			}
			stdin = bytes.NewReader(raw)
			continue
		}
		if err := fsutil.WriteAtomicFunc(filepath.Join(dir, f.Path), os.FileMode(f.Mode), func(w io.Writer) error {
			h, err := fsutil.SHA256Reader(io.TeeReader(tr, w))
			if err != nil {
				return err
			}
			if h != f.SHA256 {
				return errors.New("bootstrap file hash mismatch")
			}
			return nil
		}); err != nil {
			return req, "", nil, err
		}
	}
	if len(files) != 0 {
		return req, "", nil, errors.New("bootstrap files are missing")
	}
	if _, err := io.Copy(tarPadding{}, p); err != nil {
		return req, "", nil, err
	}
	if _, err := m.NextPart(); !errors.Is(err, io.EOF) {
		return req, "", nil, errors.New("unexpected bootstrap part")
	}
	ok = true
	return req, dir, stdin, nil
}

type tarPadding struct{}

func (tarPadding) Write(p []byte) (int, error) {
	for i, b := range p {
		if b != 0 {
			return i, errors.New("data after bootstrap tar terminator")
		}
	}
	return len(p), nil
}

// NewClient is an HTTP client for the protocol on a link's dial.sock.
func NewClient(socket string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
		DisableKeepAlives: true,
	}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// ProbeTarget asks the link which platform target is.
func ProbeTarget(ctx context.Context, client *http.Client, target string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	raw, _ := json.Marshal(Probe{target})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://warren"+ProbePath, strings.NewReader(string(raw)))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("bootstrap probe did not answer: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return "", fmt.Errorf("bootstrap probe of %s refused: %w", target, upgrade.ReadError(res))
	}
	var p Platform
	if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&p) != nil || !platform.MatchString(p.Platform) {
		return "", errors.New("bootstrap probe did not return a platform")
	}
	return p.Platform, nil
}

// Send streams a tar of the locally selected files to the link and returns
// only after the remote exit trailer arrives. The caller chooses what to do
// with remote output; a successful trailer alone never proves membership.
func Send(ctx context.Context, client *http.Client, run Run, sources map[string]Source, output io.Writer) error {
	if err := run.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Minute)
	defer cancel()
	pr, pw := io.Pipe()
	defer pr.Close()
	m := multipart.NewWriter(pw)
	go func() { _ = pw.CloseWithError(write(m, run, sources)) }()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://warren"+RunPath, pr)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", m.FormDataContentType())
	res, err := client.Do(req)
	if err != nil {
		return errors.New("bootstrap run reply was lost")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("bootstrap upload failed (HTTP %d)", res.StatusCode)
	}
	if _, err := io.Copy(output, res.Body); err != nil {
		return errors.New("bootstrap run reply was lost")
	}
	switch res.Trailer.Get(ExitHeader) {
	case "ok":
		return nil
	case "failed":
		return errors.New("bootstrap command failed on the target")
	default:
		return errors.New("bootstrap run reply was lost")
	}
}

// Source is either a file on the client or the contents of a file to put
// directly into the archive. Stdin secrets need no additional disk copy.
type Source struct {
	Path string
	Data []byte
}

func write(m *multipart.Writer, run Run, sources map[string]Source) error {
	p, err := m.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="request"`}, "Content-Type": {"application/json"}})
	if err != nil {
		return err
	}
	if err := json.NewEncoder(p).Encode(run); err != nil {
		return err
	}
	p, err = m.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="archive"`}, "Content-Type": {"application/x-tar"}})
	if err != nil {
		return err
	}
	tw := tar.NewWriter(p)
	for _, item := range run.Files {
		source, ok := sources[item.Path]
		if !ok {
			return errors.New("missing bootstrap source")
		}
		if source.Path == "" {
			if err := writeFile(tw, item, int64(len(source.Data)), bytes.NewReader(source.Data)); err != nil {
				return err
			}
			continue
		}
		f, err := os.Open(source.Path)
		if err != nil {
			return err
		}
		st, err := f.Stat()
		if err == nil {
			err = writeFile(tw, item, st.Size(), f)
		}
		_ = f.Close()
		if err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return m.Close()
}

func writeFile(tw *tar.Writer, file File, size int64, src io.Reader) error {
	if err := tw.WriteHeader(&tar.Header{Name: file.Path, Size: size, Mode: file.Mode, Typeflag: tar.TypeReg, Format: tar.FormatUSTAR}); err != nil {
		return err
	}
	_, err := io.Copy(tw, src)
	return err
}
