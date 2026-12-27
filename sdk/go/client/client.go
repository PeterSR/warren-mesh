// Package client is the Go client of Warren's service API
// (docs/service-api.md): a program run by Warren finds its sockets in
// WARREN_PROGRAM_DIR, says it is present, finds other services, opens
// streams to them, takes streams opened to it and reads its secrets.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/httpx"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Client talks to one program's service socket.
type Client struct {
	dir      string
	instance string
	hc       *http.Client
}

// DefaultInstance is the instance directory used when WARREN_INSTANCE is
// not set (a program started by hand).
const DefaultInstance = "i1"

// New uses the program directory dir; "" means WARREN_PROGRAM_DIR. The
// instance directory inside it, where in.sock goes, is WARREN_INSTANCE.
func New(dir string) (*Client, error) {
	if dir == "" {
		dir = os.Getenv("WARREN_PROGRAM_DIR")
	}
	if dir == "" {
		return nil, errors.New("client: WARREN_PROGRAM_DIR is not set")
	}
	instance := os.Getenv("WARREN_INSTANCE")
	if instance == "" || strings.ContainsAny(instance, `/\`) {
		instance = DefaultInstance
	}
	sock := filepath.Join(dir, "service.sock")
	c := &Client{dir: dir, instance: instance}
	c.hc = &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return fsutil.DialUnix(ctx, nil, sock)
	}}}
	return c, nil
}

// Error is a refusal from Warren.
type Error struct {
	Status int
	Code   string `json:"error"`
	Detail string `json:"detail"`
}

func (e *Error) Error() string { return fmt.Sprintf("warren: %d %s: %s", e.Status, e.Code, e.Detail) }

func readErr(resp *http.Response) error {
	e := &Error{Status: resp.StatusCode}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	_ = json.Unmarshal(b, e)
	if e.Code == "" {
		e.Code = resp.Header.Get("X-Warren-Error")
	}
	if e.Code == "" {
		e.Code = http.StatusText(resp.StatusCode) // as upgrade.ReadError does, so Dial and the rest agree
	}
	return e
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://warren"+path, nil)
	req.Header.Set("X-Warren-Instance", c.instance)
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return readErr(resp)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// Self is who this component is.
type Self struct {
	Name        string            `json:"name"`
	Node        string            `json:"node"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Protocols   []string          `json:"protocols"`
}

// Self asks Warren who this component is.
func (c *Client) Self(ctx context.Context) (Self, error) {
	var s Self
	return s, c.getJSON(ctx, "/v1/service/self", &s)
}

// Service is one entry of the directory.
type Service struct {
	Address     string            `json:"address"`
	Name        string            `json:"name"`
	Node        string            `json:"node"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Protocols   []string          `json:"protocols"`
	Up          bool              `json:"up"`
}

// Query filters the directory.
type Query struct {
	Selector string // Kubernetes-style label selector, e.g. "app=notes"
	Name     string
	Node     string
	Protocol string // a protocol the service offers
}

func (q Query) values() url.Values {
	v := url.Values{}
	if q.Selector != "" {
		v.Set("selector", q.Selector)
	}
	if q.Name != "" {
		v.Set("name", q.Name)
	}
	if q.Node != "" {
		v.Set("node", q.Node)
	}
	if q.Protocol != "" {
		v.Set("protocol", q.Protocol)
	}
	return v
}

// Find returns the matching services and the directory version.
func (c *Client) Find(ctx context.Context, q Query) ([]Service, string, error) {
	var out struct {
		Version  string    `json:"version"`
		Services []Service `json:"services"`
	}
	err := c.getJSON(ctx, "/v1/service/query?"+q.values().Encode(), &out)
	return out.Services, out.Version, err
}

// Watch calls f with the matching services now and after every directory
// change, until ctx ends.
func (c *Client) Watch(ctx context.Context, q Query, f func([]Service)) error {
	since := ""
	for ctx.Err() == nil {
		v := q.values()
		v.Set("watch", "1")
		v.Set("since", since)
		var out struct {
			Version  string    `json:"version"`
			Services []Service `json:"services"`
		}
		if err := c.getJSON(ctx, "/v1/service/query?"+v.Encode(), &out); err != nil {
			if ctx.Err() != nil {
				break
			}
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
			}
			continue
		}
		if out.Version != since {
			since = out.Version
			f(out.Services)
		}
	}
	return ctx.Err()
}

// CodeUnendorsed is the code of a 403 for a caller that fails the target's
// allow rules, or its own reach, only on claims that can still arrive (a
// ServiceName, verified, node endorsed): the same open can succeed once the
// endorsement reaches the node that checks the rule. Redial retries it, slowly.
const CodeUnendorsed = "unendorsed"

// unendorsedWait is the least Redial waits between tries that end in
// CodeUnendorsed; a variable so tests can shorten it.
var unendorsedWait = 5 * time.Second

// retryable says whether a refusal from Warren is worth trying again: 5xx
// (Warren or the target is busy or going away), 404 (the endpoint or target
// is not there yet, as when Warren is restarting), 408 and 429. Every other
// 4xx is a mistake in the request and would fail the same way forever.
func retryable(status int) bool {
	return status >= 500 || status == 404 || status == 408 || status == 429
}

// Present keeps this service present (up) until ctx ends, renewing the
// presence if Warren restarts. protocols may be nil (the component's own).
// A network error (Warren is not there), 5xx, 404, 408 or 429 is retried
// after 100 ms, growing to a second. After a presence that held for a while
// (Warren stopped) the first 20 failed renewals are 100 ms apart, so a
// restarted Warren has the service again within a fraction of a second. A
// presence that ended at once grows from 100 ms to a second, and one that
// another Present of this instance replaced is renewed after a second. Any
// other 4xx (a bad protocol list, say) cannot get better by asking again:
// Present returns it as an *Error.
func (c *Client) Present(ctx context.Context, protocols []string) error {
	body := "{}"
	if protocols != nil {
		b, _ := json.Marshal(map[string]any{"protocols": protocols})
		body = string(b)
	}
	fails, wait := presentFastTries, time.Duration(0)
	for ctx.Err() == nil {
		req, _ := http.NewRequestWithContext(ctx, "PUT", "http://warren/v1/service/presence", strings.NewReader(body))
		req.Header.Set("X-Warren-Instance", c.instance)
		start := now()
		held, replaced, failed := false, false, true
		resp, err := c.hc.Do(req)
		if err == nil {
			if resp.StatusCode >= 400 && !retryable(resp.StatusCode) {
				e := readErr(resp)
				resp.Body.Close()
				return e
			}
			// Warren answers 200 as soon as the presence is registered and
			// holds the body open for as long as it lasts, so how long it held
			// is known only once the body has ended.
			tail, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 400 {
				held, replaced = presentEnded(start, now(), tail)
				failed = false
			}
		}
		fails, wait = presentWait(fails, wait, held, replaced, failed)
		select {
		case <-after(jitter(wait)):
		case <-ctx.Done():
		}
	}
	return ctx.Err()
}

// presentEnded says how a presence that ended (2xx) did: whether it held for
// a while, and whether another Present of the instance replaced it (tail is
// the start of its body).
func presentEnded(start, end time.Time, tail []byte) (held, replaced bool) {
	return end.Sub(start) > presentHeld, strings.Contains(string(tail), `"ended":"replaced"`)
}

// after is time.After and now is time.Now; tests swap them to see the waits
// Redial and Present pick and to move the clock.
var (
	after = time.After
	now   = time.Now
)

// presentHeld is how long a presence must have lasted for its end to count
// as Warren stopping rather than a loop of Presents replacing each other.
const presentHeld = 2 * time.Second

// presentFastTries is how many failed renewals in a row, after a presence
// that held, wait the fast 100 ms before the wait grows.
const presentFastTries = 20

// presentWait is Present's schedule. After a presence that held (Warren
// stopped) the renewals are 100 ms apart for the first presentFastTries
// failures (Warren is back within a second), then the wait doubles to a
// second. A presence that ended at once, or failed beyond the fast phase,
// grows from 100 ms to a second, and one that another Present replaced waits
// a second, so two loops cannot replace each other many times a second.
func presentWait(fails int, wait time.Duration, held, replaced, failed bool) (int, time.Duration) {
	const fast, slow = 100 * time.Millisecond, time.Second
	switch {
	case replaced:
		return presentFastTries, slow
	case held:
		return 0, fast
	case failed && fails < presentFastTries:
		return fails + 1, fast
	default:
		return presentFastTries, min(max(wait*2, fast), slow)
	}
}

// jitter spreads d by up to 30% either way, so the streams of one program do
// not all dial again in the same instant after a restart. A variable so
// tests can pin it.
var jitter = func(d time.Duration) time.Duration {
	return d - d*3/10 + time.Duration(rand.Int64N(int64(d)*6/10+1))
}

// Dial opens a stream to the service at address ("svc@node"), speaking
// protocol ("" for the target's first). Cancelling ctx, or its deadline,
// abandons the open and closes the connection. A server that answers 101
// without Upgrade: warren-stream is refused with an *Error (status 101, code
// "bad-upgrade"), which Redial does not retry.
func (c *Client) Dial(ctx context.Context, address, protocol string) (net.Conn, error) {
	raw, err := fsutil.DialUnix(ctx, nil, filepath.Join(c.dir, "service.sock"))
	if err != nil {
		return nil, err
	}
	oc := own.Wrap(raw)
	defer oc.CloseUnlessKept()
	req, _ := http.NewRequest("POST", "http://warren/v1/service/streams", nil)
	req.Header.Set("X-Warren-Instance", c.instance)
	req.Header.Set("X-Warren-To", address)
	if protocol != "" {
		req.Header.Set("X-Warren-Protocol", protocol)
	}
	// Only ctx bounds the open (d is 0), as it always has.
	// The refusals are mapped inside the step, so that a cancel that lands
	// as the answer arrives is still decided by Step, which returns ctx.Err()
	// (a timeout to retry), not a refusal that Redial would take as final.
	err = oc.Step(ctx, 0, func() error {
		resp, err := upgrade.Dial(oc, req, "warren-stream")
		if err == nil {
			return nil
		}
		var ue *upgrade.Error
		if errors.As(err, &ue) {
			return &Error{Status: ue.Status, Code: ue.Code, Detail: ue.Detail}
		}
		if resp != nil && resp.StatusCode == http.StatusSwitchingProtocols {
			return &Error{Status: resp.StatusCode, Code: "bad-upgrade", Detail: err.Error()}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return oc.Keep(), nil
}

// DialURL is Dial for a "warren:service@node" URL, the form a config file can
// hold. "warren://service@node" means the same; the bare form is preferred
// (selector.ParseURL says what is taken). A bad URL fails before anything is
// connected.
func (c *Client) DialURL(ctx context.Context, rawURL, protocol string) (net.Conn, error) {
	// Not selector.ParseURL: selector would link yaml into every client program.
	service, node, err := grammar.ParseServiceURL(rawURL)
	if err != nil {
		return nil, err
	}
	return c.Dial(ctx, service+"@"+node, protocol)
}

// Redial keeps one stream to address open: it dials, calls use with the
// stream, and when use returns (the stream ended, or Warren restarted and cut
// it) dials again. A stream that held for 10 s is redialled at once, and the
// retries after it are every 100 ms for the first 20 failures (a Warren
// restart takes under a second), then with a backoff that grows from 200 ms
// to 30 s. A Redial that has not yet held a stream backs off from 200 ms, so
// many of them started against a target that is not up do not each hammer
// the local Warren. Each wait is spread by up to 30% either way, so the
// streams of one program do not dial in lockstep.
// A Warren restart cuts every stream, so a long-lived stream needs this or
// its own copy of it. use owns the stream and should close it. Redial returns
// when ctx ends, or when Warren refuses the open for a reason that will not
// change (a 4xx other than 404, 408 and 429: bad address, or this service is
// not allowed to open it). A 403 with code CodeUnendorsed is the exception:
// endorsements reach nodes asynchronously, so Redial keeps trying, never
// faster than every 5 seconds (after the jitter, so that is a hard minimum).
func (c *Client) Redial(ctx context.Context, address, protocol string, use func(net.Conn) error) error {
	// Outside the fast phase until a stream has held.
	fails, wait := redialFastTries, time.Duration(0)
	for ctx.Err() == nil {
		start := now()
		conn, err := c.Dial(ctx, address, protocol)
		unendorsed := false
		if err != nil {
			var e *Error
			if errors.As(err, &e) {
				if e.Status == http.StatusForbidden && e.Code == CodeUnendorsed {
					unendorsed = true
				} else if !retryable(e.Status) {
					return err
				}
			}
		} else {
			_ = use(conn)
			conn.Close()
		}
		fails, wait = redialWait(fails, wait, err == nil && now().Sub(start) > 10*time.Second)
		// The floor is only for this sleep, after the jitter: the schedule
		// keeps its own state.
		d := jitter(wait)
		if unendorsed {
			d = max(d, unendorsedWait)
		}
		select {
		case <-after(d):
		case <-ctx.Done():
		}
	}
	return ctx.Err()
}

// redialFastTries is how many failures in a row, after a stream that held,
// wait the fast 100 ms before the wait grows.
const redialFastTries = 20

// redialWait is Redial's schedule: after a stream that held (held), no wait
// and a fresh count of failures; then 100 ms for the first 20 failures in a
// row, then a wait that doubles from 200 ms to 30 s.
func redialWait(fails int, wait time.Duration, held bool) (int, time.Duration) {
	const fast, maxWait = 100 * time.Millisecond, 30 * time.Second
	switch {
	case held:
		return 0, 0
	case fails < redialFastTries:
		return fails + 1, fast
	default:
		return fails + 1, min(max(wait*2, 2*fast), maxWait)
	}
}

// Stream is a stream opened to this service.
type Stream struct {
	net.Conn         // own:ok public API since v0.1.0: a Stream is a net.Conn, whatever the connection under it is
	From      string // caller, "svc@node"
	To        string
	Protocol  string
	Labels    map[string]string // service labels asserted by the hosting node
	CallerKey string            // the Warren-authenticated hosting key
	Verified  string            // the shared ServiceName as name#uid, if verified
	ID        string            // Warren's stream id, for logs; may be empty
}

// streamPattern is the one request Warren sends on in.sock
// (docs/openapi/instream.yaml).
const streamPattern = "POST /v1/stream"

// Listen takes streams opened to this service: it serves in.sock in the
// instance directory and calls handle for each, in its own goroutine. The
// handler owns the stream. It returns when ctx ends.
func (c *Client) Listen(ctx context.Context, handle func(*Stream)) error {
	return c.ListenFunc(ctx, nil, handle)
}

// ListenFunc is Listen where accept may refuse a stream before it is
// handed over. accept sees the caller and the protocol and answers a status
// and detail: 0 (or below 400) takes the stream, a 4xx or 5xx refuses it, and
// the caller gets that status, the code "refused" and the detail. accept may
// be nil.
func (c *Client) ListenFunc(ctx context.Context, accept func(from, protocol string) (status int, detail string), handle func(*Stream)) error {
	p := filepath.Join(c.dir, c.instance, "in.sock")
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	ln, err := fsutil.ListenUnix(p)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc(streamPattern, func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "warren-stream") {
			refuse(w, 400, "bad-request", "want Upgrade: warren-stream")
			return
		}
		from, proto := r.Header.Get("X-Warren-From"), r.Header.Get("X-Warren-Protocol")
		if accept != nil {
			if status, detail := accept(from, proto); status >= 400 {
				refuse(w, status, "refused", detail)
				return
			}
		}
		// Accept sends the 101 and puts back the bytes the caller sent
		// right behind its request, which may already sit in the server's
		// buffer.
		oc, err := upgrade.Accept(w, r, "warren-stream", nil)
		if err != nil {
			return
		}
		defer oc.CloseUnlessKept()
		var labels map[string]string
		_ = json.Unmarshal([]byte(r.Header.Get("X-Warren-Caller-Labels")), &labels)
		go handle(&Stream{Conn: oc.Keep(), Labels: labels, From: from, To: r.Header.Get("X-Warren-To"), Protocol: proto, CallerKey: r.Header.Get("X-Warren-Caller-Key"), Verified: r.Header.Get("X-Warren-Verified"), ID: r.Header.Get("X-Warren-Stream")})
	})
	return httpx.Serve(ctx, &http.Server{Handler: mux}, ln)
}

// refuse answers an error as the contract writes them: the code in
// X-Warren-Error and a JSON body.
func refuse(w http.ResponseWriter, status int, code, detail string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Warren-Error", code)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "detail": detail})
}

// CloseWrite half-closes a stream (or any conn that supports it), and closes
// a conn that cannot half close. A stream is an internal connection whose
// CloseWrite answers an error that wraps errors.ErrUnsupported when its
// connection cannot half close (it is not a socket, or its layer has no half
// close); that closes it here, as a conn with no CloseWrite does, so a caller
// that half-closes to say "I am done writing" is never left with a stream that
// stays open.
func CloseWrite(c net.Conn) error {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		err := cw.CloseWrite()
		if !errors.Is(err, errors.ErrUnsupported) {
			return err
		}
		return c.Close()
	}
	if s, ok := c.(*Stream); ok {
		return CloseWrite(s.Conn)
	}
	return c.Close()
}
