// Package fetch downloads artifacts from URLs under a local fetch policy
// (https only, a bounded number of redirects that stay https, an optional
// host allow list, a size bound and a timeout) and checks that the bytes
// hash to the sha256 they were asked for. Warren's installer and the update
// plugin share it.
package fetch

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/store"
)

// DefaultName is the file name of an artifact whose URL suggests none.
const DefaultName = "artifact"

// ErrMismatch: the bytes do not hash to the sha256 they were fetched for.
var ErrMismatch = errors.New("artifact: content does not match its sha256")

// Policy is the local fetch policy for artifact URLs: https
// only, a bounded number of redirects that stay https, optional host
// allow-list, a size bound and a timeout. URLs are only ever a fallback
// after peers, and the bytes must still hash to the reference.
type Policy struct {
	// Disabled refuses every URL.
	Disabled bool
	// Hosts, if not empty, are the only hosts fetched from, redirects
	// included. An entry ".example.org" also allows its subdomains.
	Hosts []string
	// MaxRedirects bounds redirects (default 5; negative: none).
	MaxRedirects int
	// MaxBytes bounds the body (default and at most store.MaxArtifactSize).
	MaxBytes int64
	// Timeout bounds one fetch (default 10 minutes).
	Timeout time.Duration
	// Transport, for tests.
	Transport http.RoundTripper
}

func (p Policy) hostAllowed(h string) bool {
	if len(p.Hosts) == 0 {
		return true
	}
	h = strings.ToLower(h)
	for _, a := range p.Hosts {
		a = strings.ToLower(a)
		if h == a || (strings.HasPrefix(a, ".") && strings.HasSuffix(h, a)) {
			return true
		}
	}
	return false
}

// Check refuses a URL the policy does not allow.
func (p Policy) Check(raw string) (*url.URL, error) {
	if p.Disabled {
		return nil, errors.New("artifact: URL fetching is disabled")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("artifact: url: %w", err)
	}
	if u.Scheme != "https" || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("artifact: %s: only https URLs without user information", raw)
	}
	if !p.hostAllowed(u.Hostname()) {
		return nil, fmt.Errorf("artifact: host %s is not allowed by the fetch policy", u.Hostname())
	}
	return u, nil
}

// NameOf is the file name a URL suggests, or DefaultName.
func NameOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return DefaultName
	}
	n := path.Base(u.Path)
	if !ValidName(n) {
		return DefaultName
	}
	return n
}

// Fetch gets an artifact from a URL under the policy and hands the body to
// put, hashing it on the way. A body that is too large, or that does not
// hash to want (hex), fails; put must discard what it got in that case
// (the store's Put verifies on its own).
func (p Policy) Fetch(ctx context.Context, raw, want string, put func(io.Reader) error) error {
	if _, err := p.Check(raw); err != nil {
		return err
	}
	limit := p.MaxBytes
	if limit <= 0 || limit > store.MaxArtifactSize {
		limit = store.MaxArtifactSize
	}
	redirects := p.MaxRedirects
	if redirects == 0 {
		redirects = 5
	}
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	transport := p.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	client := &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) > redirects {
			return fmt.Errorf("artifact: more than %d redirects", max(redirects, 0))
		}
		if _, err := p.Check(req.URL.String()); err != nil {
			return err
		}
		return nil
	}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("artifact: %s: %s", raw, res.Status)
	}
	if res.ContentLength > limit {
		return fmt.Errorf("artifact: %s is %d bytes, more than %d", raw, res.ContentLength, limit)
	}
	h := sha256.New()
	body := &bounded{r: io.TeeReader(res.Body, h), left: limit}
	if err := put(body); err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, body); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("%w: %s served %s", ErrMismatch, raw, got)
	}
	return nil
}

type bounded struct {
	r    io.Reader
	left int64
}

func (b *bounded) Read(p []byte) (int, error) {
	if b.left <= 0 {
		var one [1]byte
		if n, _ := b.r.Read(one[:]); n > 0 {
			return 0, errors.New("artifact: body larger than allowed")
		}
		return 0, io.EOF
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.r.Read(p)
	b.left -= int64(n)
	return n, err
}

// ValidName reports whether name is a plain file name an artifact may be
// stored under: 1 to 128 characters of letters, digits, `.`, `_`, `-` and
// `+`, not starting with a dot.
func ValidName(name string) bool {
	if name == "" || len(name) > 128 || name == "." || name == ".." || strings.HasPrefix(name, ".") {
		return false
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '.' || b == '_' || b == '-' || b == '+') {
			return false
		}
	}
	return true
}
