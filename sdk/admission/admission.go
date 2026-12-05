// Package admission is the plugin side of Warren's admission contract
// (docs/admission-api.md): an admission plugin connects to admission.sock
// in its program directory, upgrades the connection to HTTP/2 with itself
// as client, takes the checks Warren asks about and answers each with a
// verdict. Warren decides; a plugin only vouches for or against a key and
// name.
package admission

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/internal/h2c"
	"github.com/warren-mesh/warren-mesh/internal/own"
)

// Socket is the file name of the admission socket in a program directory.
const Socket = "admission.sock"

// Directions of a check.
const (
	// In: a node asks to join this mesh.
	In = "in"
	// Out: this node is joining and judges the node it contacted.
	Out = "out"
)

// Route is the channel a check came through, given only when it came
// through the plugin's own program.
type Route struct {
	Component string `json:"component"`
	Name      string `json:"name"`
	Address   string `json:"address"`
}

// Check is one question: may Key join (or, for Out, be trusted) under
// Claim? Code is `valid` when an invite of this node was presented (for
// Out: when the contacted key matches the invite), `none` otherwise.
type Check struct {
	ID        string `json:"id"`
	Direction string `json:"direction"`
	Claim     string `json:"claim"`
	Key       string `json:"key"`
	Route     *Route `json:"route,omitempty"`
	Code      string `json:"code"`
}

// Verdict answers a check: `accept` with the node name the plugin vouches
// for, `reject` with an error code, or `pass`.
type Verdict struct {
	Verdict string `json:"verdict"`
	Node    string `json:"node,omitempty"`
	Error   string `json:"error,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

// Accept vouches for the node name.
func Accept(node, detail string) Verdict {
	return Verdict{Verdict: "accept", Node: node, Detail: detail}
}

// Reject refuses with an error code such as `untrusted`.
func Reject(code, detail string) Verdict {
	return Verdict{Verdict: "reject", Error: code, Detail: detail}
}

// Pass has no opinion.
func Pass() Verdict { return Verdict{Verdict: "pass"} }

// Session is what Warren says at the handshake.
type Session struct {
	ID      string
	Node    string // this node's name
	NodeKey string // this node's key
	// Config is the Admission object's `config`, as JSON; nil when it has
	// none.
	Config json.RawMessage
}

// Plugin is an admission plugin.
type Plugin struct {
	// Dir is the program directory (WARREN_PROGRAM_DIR).
	Dir string
	// Version is the plugin's software version, sent at the handshake.
	Version string
	// Judge answers one check. It runs in its own goroutine and should
	// answer within a few seconds: Warren counts a check unanswered within
	// the Admission's `timeout` (default 10 seconds, at most 60) as a
	// reject.
	Judge func(context.Context, Session, Check) Verdict
	// OnSession, if set, is called with each new session.
	OnSession func(Session)
	Log       *slog.Logger

	BackoffMin, BackoffMax time.Duration // defaults 1 s and 30 s
}

func (p *Plugin) log() *slog.Logger {
	if p.Log == nil {
		return slog.Default()
	}
	return p.Log
}

// Run holds a session until ctx ends, starting a new one with backoff
// whenever it ends.
func (p *Plugin) Run(ctx context.Context) error {
	lo, hi := p.BackoffMin, p.BackoffMax
	if lo <= 0 {
		lo = time.Second
	}
	if hi <= 0 {
		hi = 30 * time.Second
	}
	wait := lo
	for ctx.Err() == nil {
		up, err := p.Serve(ctx)
		if ctx.Err() != nil {
			break
		}
		if up {
			wait = lo
		}
		p.log().Debug("admission session ended", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(wait*2, hi)
	}
	return ctx.Err()
}

// Serve holds one session: it reports whether the handshake succeeded and
// why the session ended.
func (p *Plugin) Serve(ctx context.Context) (bool, error) {
	if p.Judge == nil {
		return false, errors.New("admission: no Judge")
	}
	body, _ := json.Marshal(map[string]any{"software_version": p.Version, "versions": []int{1}})
	conn, hdr, err := handshake(ctx, filepath.Join(p.Dir, Socket), body)
	if err != nil {
		return false, err
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer conn.CloseUnlessKept()
	// A long-lived watch on the session, not a step: the context ending
	// wakes the blocked checks request, and the deferred close above frees
	// the connection.
	stop := context.AfterFunc(sctx, conn.Interrupt) // own:ok the session's lifetime watch, interrupt only
	defer stop()
	s := Session{ID: hdr.Get("X-Warren-Admission-Session"), Node: hdr.Get("X-Warren-Node"), NodeKey: hdr.Get("X-Warren-Node-Key")}
	if c := hdr.Get("X-Warren-Admission-Config"); c != "" {
		raw, err := base64.RawURLEncoding.DecodeString(c)
		if err != nil || !json.Valid(raw) {
			return false, errors.New("admission: malformed config at the handshake")
		}
		s.Config = raw
	}
	if p.OnSession != nil {
		p.OnSession(s)
	}
	hc := h2c.ConnClient(conn)
	for {
		req, err := http.NewRequestWithContext(sctx, http.MethodGet, "http://warren/v1/admission/checks?wait=30", nil)
		if err != nil {
			return true, err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return true, err
		}
		var out struct {
			Checks []Check `json:"checks"`
		}
		err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return true, fmt.Errorf("admission: GET checks: %s", resp.Status)
		}
		if err != nil {
			return true, err
		}
		for _, c := range out.Checks {
			go func() {
				v := p.Judge(sctx, s, c)
				if err := verdict(sctx, hc, c.ID, v); err != nil {
					p.log().Debug("verdict not sent", "id", c.ID, "err", err)
				}
			}()
		}
	}
}

func verdict(ctx context.Context, hc *http.Client, id string, v Verdict) error {
	b, _ := json.Marshal(v)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://warren/v1/admission/checks/"+url.PathEscape(id)+"/verdict", bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("admission: verdict: %s", resp.Status)
	}
	return nil
}

// handshake upgrades a connection to admission.sock. The caller owns the
// connection it returns.
func handshake(ctx context.Context, sock string, body []byte) (*own.Conn, http.Header, error) {
	raw, err := fsutil.DialUnix(ctx, nil, sock)
	if err != nil {
		return nil, nil, err
	}
	c := own.Wrap(raw)
	defer c.CloseUnlessKept()
	head := fmt.Sprintf("POST /v1/admission/handshake HTTP/1.1\r\nHost: warren\r\nConnection: Upgrade\r\nUpgrade: h2c-warren\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", len(body))
	var hdr http.Header
	err = c.Step(ctx, 10*time.Second, func() error {
		if _, err := io.WriteString(c, head); err != nil {
			return err
		}
		if _, err := c.Write(body); err != nil {
			return err
		}
		br := bufio.NewReader(c)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusSwitchingProtocols {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			return fmt.Errorf("admission: handshake: %s %s", resp.Status, strings.TrimSpace(string(b)))
		}
		c.Unread(br)
		hdr = resp.Header
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return c.Keep(), hdr, nil
}
