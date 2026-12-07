// Package store is the Go client of Warren's store API (docs/store-api.md):
// a program with a committed StoreAccess role reads and watches its view of
// the store, publishes Status, applies Distributions, moves artifacts and
// manages local Children through `$WARREN_PROGRAM_DIR/store.sock`. What it
// may do is decided by Warren from the role's grant on every call.
package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// MaxArtifactSize bounds one artifact: Warren refuses larger uploads.
const MaxArtifactSize = 1 << 30

// Socket is the file name of the store socket in a program directory.
const Socket = "store.sock"

// Client talks to one program's store socket.
type Client struct {
	hc *http.Client
}

// New connects to store.sock in a program directory (WARREN_PROGRAM_DIR
// when dir is empty). Nothing is dialled until the first call.
func New(dir string) (*Client, error) {
	if dir == "" {
		return nil, errors.New("store: no program directory")
	}
	return NewSocket(filepath.Join(dir, Socket)), nil
}

// NewSocket uses an explicit socket path.
func NewSocket(path string) *Client {
	return &Client{hc: &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return fsutil.DialUnix(ctx, nil, path)
	}}}}
}

// Close drops idle connections.
func (c *Client) Close() { c.hc.CloseIdleConnections() }

// Error is an error answer from Warren: the HTTP status, the error code
// (X-Warren-Error, such as `refused`, `no-target`, `not-wanted`) and its
// detail.
type Error struct {
	Status int
	Code   string
	Detail string
}

func (e *Error) Error() string { return fmt.Sprintf("warren: %d %s: %s", e.Status, e.Code, e.Detail) }

// IsCode reports whether err is a Warren answer with the code.
func IsCode(err error, code string) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == code
}

func readError(res *http.Response) error {
	var e struct {
		Error  string `json:"error"`
		Detail string `json:"detail"`
	}
	b, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	_ = json.Unmarshal(b, &e)
	if e.Error == "" {
		e.Error = res.Header.Get("X-Warren-Error")
	}
	return &Error{Status: res.StatusCode, Code: e.Error, Detail: e.Detail}
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://warren"+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		return readError(res)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
		return nil
	}
	return json.NewDecoder(io.LimitReader(res.Body, 64<<20)).Decode(out)
}

// Metadata is an object's identity as the store shows it.
type Metadata struct {
	Name        string            `json:"name"`
	Scope       string            `json:"scope"`
	Created     string            `json:"created,omitempty"`
	UID         string            `json:"uid,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
	Owners      []Owner           `json:"owners,omitempty"`
}

// Owner is a reference from an object to what owns it.
type Owner struct {
	Kind  string `json:"kind"`
	Scope string `json:"scope"`
	Name  string `json:"name"`
	UID   string `json:"uid"`
}

// Object is a signed object. Spec holds a wish, Body a fact; both are left
// as JSON for the caller to decode by kind.
type Object struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Metadata   Metadata        `json:"metadata"`
	Spec       json.RawMessage `json:"spec,omitempty"`
	Body       json.RawMessage `json:"body,omitempty"`
}

// Entry is one object of the view with its version's digest, signer and
// sequence number.
type Entry struct {
	Object Object `json:"object"`
	Digest string `json:"digest"`
	Signer string `json:"signer"`
	Seq    uint64 `json:"seq"`
}

// Filter narrows a view to a kind, a full key scope and exact object names
// (at most 8); empty fields do not narrow.
type Filter struct {
	Kind, Scope string
	Names       []string
}

func (f Filter) query(since string) string {
	q := url.Values{}
	if f.Kind != "" {
		q.Set("kind", f.Kind)
	}
	if f.Scope != "" {
		q.Set("scope", f.Scope)
	}
	for _, n := range f.Names {
		q.Add("name", n)
	}
	if since != "" {
		q.Set("since", since)
	}
	if len(q) == 0 {
		return ""
	}
	return "?" + q.Encode()
}

// View is an answer to a read or a watch. With Reset the caller replaces
// its view with Objects; without it the view is unchanged. Version is the
// cursor for the next call.
type View struct {
	Version string  `json:"version"`
	Reset   bool    `json:"reset"`
	Objects []Entry `json:"objects"`
}

// Objects reads the view (GET /v1/store/objects). With since equal to the
// current version the answer has Reset false and no objects.
func (c *Client) Objects(ctx context.Context, f Filter, since string) (View, error) {
	var v View
	err := c.do(ctx, http.MethodGet, "/v1/store/objects"+f.query(since), nil, &v)
	return v, err
}

// Watch waits up to 25 seconds for the view to differ from since (GET
// /v1/store/watch), then answers as Objects does.
func (c *Client) Watch(ctx context.Context, f Filter, since string) (View, error) {
	var v View
	err := c.do(ctx, http.MethodGet, "/v1/store/watch"+f.query(since), nil, &v)
	return v, err
}

// Change is Warren's answer to a write: the object, its outcome
// (`committed`, `unchanged`, ...), the new version's digest and the
// generation that committed it.
type Change struct {
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	Outcome    string `json:"outcome"`
	Reason     string `json:"reason,omitempty"`
	Digest     string `json:"digest,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
}

// PutStatus publishes a Status named `x.<program>.<name>[.<uid>]` with the
// body (PUT /v1/store/objects). The role needs `write: [Status]`; Warren
// signs it with the node key.
func (c *Client) PutStatus(ctx context.Context, name string, body any) (Change, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return Change{}, err
	}
	in := map[string]any{"apiVersion": "warren/v1", "kind": "Status", "metadata": map[string]string{"name": name}, "body": json.RawMessage(raw)}
	var out Change
	err = c.do(ctx, http.MethodPut, "/v1/store/objects", in, &out)
	return out, err
}

// PutChild creates or updates a local Child (PUT /v1/store/children/<name>)
// with spec, its `services` and `reach`. The role needs `children: true`.
func (c *Client) PutChild(ctx context.Context, name string, spec any) (Change, error) {
	var out Change
	err := c.do(ctx, http.MethodPut, "/v1/store/children/"+url.PathEscape(name), map[string]any{"spec": spec}, &out)
	return out, err
}

// DeleteChild deletes a local Child.
func (c *Client) DeleteChild(ctx context.Context, name string) (Change, error) {
	var out Change
	err := c.do(ctx, http.MethodDelete, "/v1/store/children/"+url.PathEscape(name), nil, &out)
	return out, err
}

// Distribution identifies the Distribution version an apply answer is
// about.
type Distribution struct {
	Digest  string `json:"digest"`
	UID     string `json:"uid"`
	Name    string `json:"name"`
	Creator string `json:"creator"`
	Version string `json:"version,omitempty"`
	// Bundle is the hex sha256 of the bundle for this node's platform,
	// empty for inline objects.
	Bundle string `json:"bundle,omitempty"`
	// Format is the bundle format.
	Format int `json:"format,omitempty"`
}

// Want is an artifact the node still needs: its hex sha256, a file name
// and, when a bundle names them, URLs.
type Want struct {
	SHA256 string   `json:"sha256"`
	Name   string   `json:"name,omitempty"`
	URLs   []string `json:"urls,omitempty"`
}

// ApplyResult is Warren's decision about a Distribution version on this
// node and every artifact the node still needs.
type ApplyResult struct {
	Distribution Distribution `json:"distribution"`
	State        string       `json:"state"`
	Detail       string       `json:"detail,omitempty"`
	Conflicts    []string     `json:"conflicts,omitempty"`
	Generation   uint64       `json:"generation,omitempty"`
	Artifacts    []Want       `json:"artifacts"`
}

// Apply asks Warren to reconcile Distributions now (unless nothing in the
// store changed since its last reconcile, local or received from a peer) and
// answers about the version with the digest (POST /v1/store/apply). The role needs
// `apply: true`.
func (c *Client) Apply(ctx context.Context, digest string) (ApplyResult, error) {
	var out ApplyResult
	err := c.do(ctx, http.MethodPost, "/v1/store/apply", map[string]string{"distribution": digest}, &out)
	return out, err
}

// ParseRef reads `sha256:<hex>` or a bare hex digest and returns the hex.
func ParseRef(ref string) (string, error) {
	h := strings.TrimPrefix(ref, "sha256:")
	if b, err := hex.DecodeString(h); err != nil || len(b) != sha256.Size || h != strings.ToLower(h) {
		return "", fmt.Errorf("artifact: %q is not sha256:<64 lowercase hex>", ref)
	}
	return h, nil
}

func artifactPath(h string) (string, error) {
	h, err := ParseRef(h)
	return "http://warren/v1/store/artifacts/sha256:" + h, err
}

// HasArtifact reports whether the node's artifact store holds the artifact
// (HEAD /v1/store/artifacts/sha256:<hex>).
func (c *Client) HasArtifact(ctx context.Context, h string) (bool, error) {
	u, err := artifactPath(h)
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return false, err
	}
	res, err := c.hc.Do(req)
	if err != nil {
		return false, err
	}
	res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}
	return false, &Error{Status: res.StatusCode, Code: res.Header.Get("X-Warren-Error")}
}

// OpenArtifact streams an artifact from the node's store. The caller closes
// the reader; size is the length Warren announced, -1 when unknown. Whoever
// keeps the bytes verifies their hash.
func (c *Client) OpenArtifact(ctx context.Context, h string) (r io.ReadCloser, size int64, err error) {
	u, err := artifactPath(h)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, 0, err
	}
	res, err := c.hc.Do(req)
	if err != nil {
		return nil, 0, err
	}
	if res.StatusCode != http.StatusOK {
		defer res.Body.Close()
		return nil, 0, readError(res)
	}
	return res.Body, res.ContentLength, nil
}

// PutArtifact uploads an artifact the node needs (PUT
// /v1/store/artifacts/sha256:<hex>); size is its length, or -1 when
// unknown. Warren hashes the bytes and keeps them only when they match
// (`mismatch` otherwise) and only when the node wants them (`not-wanted`).
func (c *Client) PutArtifact(ctx context.Context, h string, r io.Reader, size int64) error {
	u, err := artifactPath(h)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, r)
	if err != nil {
		return err
	}
	if size >= 0 {
		req.ContentLength = size
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return readError(res)
	}
	return nil
}
