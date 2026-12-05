// Package upgrade turns an HTTP/1.1 request into a raw connection: the server
// answers 101 and takes the connection over; the client sends the request,
// reads the 101 and keeps using the connection. Every plugin session, channel
// and stream in Warren starts this way.
package upgrade

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/own"
)

// Accept answers r with 101 for protocol proto, with extra headers, and
// returns the raw connection. Bytes the server already buffered are not lost.
// The connection is an *own.Conn, whose owner is the caller.
func Accept(w http.ResponseWriter, r *http.Request, proto string, extra http.Header) (net.Conn, error) {
	c, err := AcceptConn(w, r, proto, func(*own.Conn) http.Header { return extra })
	if err != nil {
		return nil, err
	}
	return c, nil
}

// AcceptConn is Accept that returns the *own.Conn, with the extra headers
// chosen once the connection is taken over: extra gets it, holding what the
// server buffered past the request as Buffered bytes, before anything is
// written. A connection that hijacks from a server that already holds it as
// an *own.Conn (httpx.ServeOne) is used as it is. If the 101 cannot be
// written the connection is closed.
func AcceptConn(w http.ResponseWriter, r *http.Request, proto string, extra func(c *own.Conn) http.Header) (*own.Conn, error) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), proto) {
		return nil, fmt.Errorf("upgrade: want Upgrade: %s", proto)
	}
	rc := http.NewResponseController(w)
	hc, rw, err := rc.Hijack()
	if err != nil {
		return nil, err
	}
	c := adopt(hc)
	c.Unread(rw.Reader)
	var b bytes.Buffer
	b.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + proto + "\r\n")
	if extra != nil {
		_ = extra(c).Write(&b)
	}
	b.WriteString("\r\n")
	if _, err := c.Write(b.Bytes()); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// adopt is the *own.Conn of c: c itself if it is one (a connection that a
// server of httpx.ServeOne hands out), else c wrapped. It is for the
// functions here that take a connection over, as their documentation says.
func adopt(c net.Conn) *own.Conn {
	if oc, ok := c.(*own.Conn); ok {
		return oc
	}
	return own.Wrap(c) // own:ok the caller gives the connection up, as documented
}

// WantUpgrade checks that r asks to switch to proto. If not it answers 400
// bad-request and returns false: a handler that goes on to Accept must not
// leave a plain request without an answer.
func WantUpgrade(w http.ResponseWriter, r *http.Request, proto string) bool {
	if strings.EqualFold(r.Header.Get("Upgrade"), proto) {
		return true
	}
	WriteError(w, http.StatusBadRequest, "bad-request", "want Upgrade: "+proto)
	return false
}

// Dial sends req on c and expects 101 with Upgrade: proto. On success it
// returns the connection (an *own.Conn, with any bytes read past the
// response) and the response; on any other status it returns an *Error with
// the decoded body. c is not closed on failure.
func Dial(c net.Conn, req *http.Request, proto string) (net.Conn, *http.Response, error) {
	oc := adopt(c)
	resp, err := DialConn(oc, req, proto)
	if err != nil {
		return nil, resp, err
	}
	return oc, resp, nil
}

// DialConn is Dial on a connection that is already an *own.Conn: it sends
// req, reads the answer and, on 101, puts back what it read past it
// (Unread). The caller sets any deadline, with Step.
func DialConn(c *own.Conn, req *http.Request, proto string) (*http.Response, error) {
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", proto)
	if req.Host == "" {
		req.Host = "warren"
	}
	if err := req.Write(c); err != nil {
		return nil, err
	}
	resp, br, err := ReadResponse(c, req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		defer resp.Body.Close()
		return resp, ReadError(resp)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), proto) {
		return resp, fmt.Errorf("upgrade: server switched to %q, want %q", resp.Header.Get("Upgrade"), proto)
	}
	c.Unread(br)
	return resp, nil
}

// MaxHeaderBytes bounds the status line and headers of an answer read with
// ReadResponse (and so Dial). net/http reads them without a limit, so the far
// side, which can be another member or a sandboxed Child, could otherwise
// make this side buffer headers until it runs out of memory. Warren's own
// answers here are a few hundred bytes.
const MaxHeaderBytes = 64 << 10

// ErrHeaderTooLarge is a status line and headers over their limit.
var ErrHeaderTooLarge = errors.New("upgrade: response headers over the limit")

// HeaderLimit reads from R and fails once Left bytes have been read, until
// Lift is called: net/http parses the headers through it, then the body or
// upgraded protocol reads on without the limit.
type HeaderLimit struct {
	R      io.Reader
	Left   int64
	Err    error // returned at the limit; ErrHeaderTooLarge if nil
	lifted bool
}

func (h *HeaderLimit) Read(b []byte) (int, error) {
	if h.lifted {
		return h.R.Read(b)
	}
	if h.Left <= 0 {
		if h.Err != nil {
			return 0, h.Err
		}
		return 0, ErrHeaderTooLarge
	}
	n, err := h.R.Read(b[:min(int64(len(b)), h.Left)])
	h.Left -= int64(n)
	return n, err
}

// Lift ends the limit.
func (h *HeaderLimit) Lift() { h.lifted = true }

// ReadResponse reads an answer to req from r, at most MaxHeaderBytes of status
// line and headers. The returned reader holds what was read past them and
// reads on from r without a limit.
func ReadResponse(r io.Reader, req *http.Request) (*http.Response, *bufio.Reader, error) {
	limit := &HeaderLimit{R: r, Left: MaxHeaderBytes}
	br := bufio.NewReader(limit)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		return nil, nil, err
	}
	limit.Lift()
	return resp, br, nil
}

// Error is a refusal: the status and the Warren error code.
type Error struct {
	Status int
	Code   string `json:"error"`
	Detail string `json:"detail"`
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("%d %s: %s", e.Status, e.Code, e.Detail)
	}
	return fmt.Sprintf("%d %s", e.Status, e.Code)
}

// ReadError decodes a non-2xx answer.
func ReadError(resp *http.Response) error {
	e := &Error{Status: resp.StatusCode}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	_ = json.Unmarshal(b, e)
	if e.Code == "" {
		e.Code = resp.Header.Get("X-Warren-Error")
	}
	if e.Code == "" {
		e.Code = http.StatusText(resp.StatusCode)
	}
	return e
}

// IsCode reports whether err is an *Error with the given code.
func IsCode(err error, code string) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == code
}

// Wrap returns c reading first what br has buffered. It keeps CloseWrite.
func Wrap(c net.Conn, br *bufio.Reader) net.Conn {
	if br == nil || br.Buffered() == 0 {
		return c
	}
	n := br.Buffered()
	b, _ := br.Peek(n)
	return &bufConn{Conn: c, r: io.MultiReader(bytes.NewReader(append([]byte(nil), b...)), c)}
}

type bufConn struct {
	net.Conn
	r io.Reader
}

func (b *bufConn) Read(p []byte) (int, error) { return b.r.Read(p) }

// CloseWrite half-closes the underlying connection if it can.
func (b *bufConn) CloseWrite() error { return CloseWrite(b.Conn) }

// CloseWrite half-closes c if it supports it, or closes it. An *own.Conn
// whose layers have no half close answers errors.ErrUnsupported, which here
// also closes.
func CloseWrite(c net.Conn) error {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		err := cw.CloseWrite()
		if !errors.Is(err, errors.ErrUnsupported) {
			return err
		}
	}
	return c.Close()
}

// Pipe copies between a and b in both directions, passing on half closes,
// and closes both when both directions have ended. It returns then. A copy
// that ends with an error (a reset, a failed write) is not a half close: it
// aborts both ends at once. Pipe owns a and b.
func Pipe(a, b net.Conn) { PipeCount(a, b) }

// PipeCount is Pipe, and returns the bytes copied from a to b and from b to a.
func PipeCount(a, b net.Conn) (ab, ba int64) {
	return own.Pipe(context.Background(), adopt(a), adopt(b))
}

// WriteError writes a Warren error answer.
func WriteError(w http.ResponseWriter, status int, code, detail string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Warren-Error", code)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "detail": detail})
}

// WriteJSON writes v with status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ReadJSON decodes a request body of at most n bytes into v. It ignores
// fields it does not know and does not validate: it is for payloads that
// cross versions (peer protocol, record bodies, warren-update/1 reports).
// Operator APIs use ReadJSONStrict, plugin-facing APIs ReadJSONLenient.
func ReadJSON(r *http.Request, n int64, v any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, n))
	return dec.Decode(v)
}

// ErrTooLarge is a body over the limit of its endpoint.
var ErrTooLarge = errors.New("body too large")

// Validator is a request struct that checks its own required fields, sizes
// and enums. ReadJSONStrict calls it after decoding.
type Validator interface{ Validate() error }

// ReadJSONStrict decodes the body of a request to an operator API into v: at
// most n bytes, one JSON value, no field v does not declare, and then
// v.Validate() if v is a Validator. An empty body is an error. Operator APIs
// (control, POST /releases) refuse unknown fields on purpose: a typo must
// fail, not be dropped. Records
// and the peer protocol do not use this (see ReadJSON).
func ReadJSONStrict(r *http.Request, n int64, v any) error { return readStrict(r, n, v, false) }

// ReadJSONStrictOptional is ReadJSONStrict where an empty body means "no
// fields" (v is still validated).
func ReadJSONStrictOptional(r *http.Request, n int64, v any) error {
	return readStrict(r, n, v, true)
}

// ReadJSONLenient is ReadJSONStrict for plugin-facing APIs: at most n bytes,
// one JSON value, fields v does not declare are ignored (plugins are deployed
// over the mesh at different versions), then v.Validate(): known fields,
// sizes and enums are still checked. An empty body is an error.
func ReadJSONLenient(r *http.Request, n int64, v any) error { return readJSON(r, n, v, false, false) }

// ReadJSONLenientOptional is ReadJSONLenient where an empty body means "no
// fields" (v is still validated).
func ReadJSONLenientOptional(r *http.Request, n int64, v any) error {
	return readJSON(r, n, v, true, false)
}

func readStrict(r *http.Request, n int64, v any, optional bool) error {
	return readJSON(r, n, v, optional, true)
}

func readJSON(r *http.Request, n int64, v any, optional, strict bool) error {
	b, err := io.ReadAll(io.LimitReader(r.Body, n+1))
	if err != nil {
		return fmt.Errorf("reading the body: %w", err)
	}
	if int64(len(b)) > n {
		return fmt.Errorf("%w: at most %d bytes", ErrTooLarge, n)
	}
	if len(bytes.TrimSpace(b)) == 0 {
		if !optional {
			return errors.New("the body is empty, want a JSON object")
		}
	} else {
		dec := json.NewDecoder(bytes.NewReader(b))
		if strict {
			dec.DisallowUnknownFields()
		}
		if err := dec.Decode(v); err != nil {
			return fmt.Errorf("bad JSON body: %w", err)
		}
		if _, err := dec.Token(); err != io.EOF {
			return errors.New("bad JSON body: data after the JSON value")
		}
	}
	if val, ok := v.(Validator); ok {
		return val.Validate()
	}
	return nil
}

// WriteBodyError answers a body ReadJSONStrict refused: 413 too-large for a
// body over the limit, else 400 bad-request with the reason as detail.
func WriteBodyError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrTooLarge) {
		WriteError(w, http.StatusRequestEntityTooLarge, "too-large", err.Error())
		return
	}
	WriteError(w, http.StatusBadRequest, "bad-request", err.Error())
}

// Mux is an http.ServeMux that remembers the patterns it was given, so a
// test can compare what an API serves with its OpenAPI document.
type Mux struct {
	*http.ServeMux
	patterns []string
}

// NewMux makes an empty Mux.
func NewMux() *Mux { return &Mux{ServeMux: http.NewServeMux()} }

// Handle registers h for pattern.
func (m *Mux) Handle(pattern string, h http.Handler) {
	m.patterns = append(m.patterns, pattern)
	m.ServeMux.Handle(pattern, h)
}

// HandleFunc registers f for pattern.
func (m *Mux) HandleFunc(pattern string, f func(http.ResponseWriter, *http.Request)) {
	m.Handle(pattern, http.HandlerFunc(f))
}

// Patterns are the patterns registered, as "METHOD /path" (or just "/path").
func (m *Mux) Patterns() []string { return append([]string(nil), m.patterns...) }
