package wglink

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// AdvertName is the Status object that carries a node's advert.
const AdvertName = "x." + Program + ".endpoint"

// Candidate kinds of version 1. Readers ignore other kinds.
const (
	KindConfig = "config"
	KindLocal  = "local"
)

// Limits a reader enforces. A body that breaks one is ignored whole.
const (
	advertVersion = 1
	MaxCandidates = 8  // known kinds only
	MaxRawEntries = 32 // all entries, known or not: bounds the parsing work
	MaxAddrLen    = 270
	MaxNameLen    = 63
	maxBodyLen    = 8192
	advertDetail  = Program + " v1"
)

// ErrVersion says the advert is of a version this reader does not know. It is
// skipped, not reported as damaged.
var ErrVersion = errors.New("advert version not known")

// Candidate is one address a node can be reached at: host:port, the host an IP
// literal or a DNS name.
type Candidate struct {
	Addr string `json:"addr"`
	Kind string `json:"kind"`
}

// Advert is a validated advert of one node.
type Advert struct {
	Node       string
	Key        string // WireGuard public key, hex
	Name       string
	Candidates []Candidate
}

type wireAdvert struct {
	V          int         `json:"v"`
	Key        string      `json:"key"`
	Name       string      `json:"name"`
	Transport  string      `json:"transport"`
	Candidates []Candidate `json:"candidates"`
}

type wireBody struct {
	State  string     `json:"state"`
	Detail string     `json:"detail"`
	WG     wireAdvert `json:"wg"`
}

// SanitizeName makes a display name of s: printable characters only, at most
// 63 bytes, cut on a character boundary.
func SanitizeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r == utf8.RuneError || !unicode.IsPrint(r) {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > MaxNameLen {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

// EncodeBody is the canonical body of this node's advert: a fixed field order,
// no counters, the candidates in the order given. The same input always gives
// the same bytes, so the publish rule can compare bodies.
func EncodeBody(key, name string, cands []Candidate) ([]byte, error) {
	if !ValidKey(key) {
		return nil, errors.New("advert key is not a valid public key")
	}
	if name != SanitizeName(name) {
		return nil, errors.New("advert name is not printable or too long")
	}
	if len(cands) > MaxCandidates {
		return nil, fmt.Errorf("advert has more than %d candidates", MaxCandidates)
	}
	body := wireBody{State: "up", Detail: advertDetail, WG: wireAdvert{V: advertVersion, Key: key, Name: name,
		Transport: "netstack", Candidates: make([]Candidate, 0, len(cands))}}
	for _, c := range cands {
		if _, err := splitHostPort(c.Addr); err != nil {
			return nil, fmt.Errorf("candidate %q: %w", c.Addr, err)
		}
		body.WG.Candidates = append(body.WG.Candidates, c)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(body); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// ParseBody validates the body of the advert node published. check must have
// the mesh's tunnel prefix and is applied to IP literals: a literal that fails
// drops that candidate only. Unknown fields and candidate kinds are ignored,
// as are state and detail; an entry of an unknown kind is skipped unread, does
// not count toward the 8, and is bounded only by MaxRawEntries. An advert of
// another version returns ErrVersion; any other limit broken returns an error
// and the whole advert is to be ignored. Like every Go decoder, this one
// matches field names without regard to case and takes the last of a repeated
// key; the author signs its own advert, so nothing depends on it.
func ParseBody(node string, body []byte, check AddrCheck) (Advert, error) {
	if len(body) > maxBodyLen {
		return Advert{}, fmt.Errorf("advert body is over %d bytes", maxBodyLen)
	}
	if !check.Valid() {
		return Advert{}, errors.New("address check has no tunnel prefix")
	}
	var raw struct {
		WG *struct {
			V          json.RawMessage   `json:"v"`
			Key        string            `json:"key"`
			Name       string            `json:"name"`
			Candidates []json.RawMessage `json:"candidates"`
		} `json:"wg"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return Advert{}, fmt.Errorf("advert is not valid: %w", err)
	}
	if raw.WG == nil || len(raw.WG.V) == 0 {
		return Advert{}, errors.New("advert has no wg.v")
	}
	if !bytes.Equal(bytes.TrimSpace(raw.WG.V), []byte(strconv.Itoa(advertVersion))) {
		return Advert{}, ErrVersion
	}
	if !ValidKey(raw.WG.Key) {
		return Advert{}, errors.New("advert key is not 64 lowercase hex characters, or is all zero")
	}
	if n := raw.WG.Name; len(n) > MaxNameLen || n != SanitizeName(n) {
		return Advert{}, errors.New("advert name is not printable or is over 63 bytes")
	}
	if len(raw.WG.Candidates) > MaxRawEntries {
		return Advert{}, fmt.Errorf("advert has more than %d candidate entries", MaxRawEntries)
	}
	ad := Advert{Node: node, Key: raw.WG.Key, Name: raw.WG.Name}
	known := 0
	for _, entry := range raw.WG.Candidates {
		// An entry of a kind this reader does not know is skipped before
		// anything else of it is read, so a later version can add kinds
		// whose addr has another shape without breaking this reader.
		var head struct {
			Kind string          `json:"kind"`
			Addr json.RawMessage `json:"addr"`
		}
		if json.Unmarshal(entry, &head) != nil || (head.Kind != KindConfig && head.Kind != KindLocal) {
			continue
		}
		known++
		if known > MaxCandidates {
			return Advert{}, fmt.Errorf("advert has more than %d candidates", MaxCandidates)
		}
		var c Candidate
		if err := json.Unmarshal(entry, &c); err != nil {
			return Advert{}, fmt.Errorf("candidate is not valid: %w", err)
		}
		hp, err := splitHostPort(c.Addr)
		if err != nil {
			return Advert{}, fmt.Errorf("candidate %q: %w", c.Addr, err)
		}
		if hp.ip.IsValid() && !check.Allowed(hp.ip) {
			continue
		}
		ad.Candidates = append(ad.Candidates, c)
	}
	return ad, nil
}

// AddrCheck is the address check of the advert: which addresses a node may be
// told to send to.
type AddrCheck struct {
	Tunnel        netip.Prefix // this mesh's tunnel /48
	AllowLoopback bool
}

// Valid reports whether the check has the tunnel /48 it needs; without it
// the tunnel /48 would silently go unchecked.
func (c AddrCheck) Valid() bool { return c.Tunnel.IsValid() && c.Tunnel.Bits() == 48 }

// Allowed reports whether a may be a destination. An IPv4-mapped IPv6 address
// is judged as the IPv4 address it stands for. Unspecified, multicast,
// broadcast, link-local, zoned and tunnel addresses fail, and loopback fails
// unless AllowLoopback is set.
func (c AddrCheck) Allowed(a netip.Addr) bool {
	if !a.IsValid() || a.Zone() != "" {
		return false
	}
	a = a.Unmap()
	switch {
	case a.IsUnspecified(), a.IsMulticast(), a.IsLinkLocalUnicast(), a == netip.AddrFrom4([4]byte{255, 255, 255, 255}):
		return false
	case c.Tunnel.IsValid() && c.Tunnel.Contains(a):
		return false
	case a.IsLoopback() && !c.AllowLoopback:
		return false
	}
	return true
}

// hostPort is a candidate address taken apart.
type hostPort struct {
	host string     // lower-case DNS name, empty for a literal
	ip   netip.Addr // the literal, zero for a name
	port uint16
}

// splitHostPort parses host:port: a port from 1 to 65535, a host that is an IP
// literal or a DNS name, at most 270 bytes in all.
func splitHostPort(s string) (hostPort, error) {
	var hp hostPort
	if len(s) > MaxAddrLen {
		return hp, fmt.Errorf("longer than %d bytes", MaxAddrLen)
	}
	h, p, err := net.SplitHostPort(s)
	if err != nil {
		return hp, errors.New("not host:port")
	}
	port, err := strconv.ParseUint(p, 10, 16)
	if err != nil || port == 0 || p != strconv.FormatUint(port, 10) {
		return hp, errors.New("port is not from 1 to 65535")
	}
	hp.port = uint16(port)
	if ip, err := netip.ParseAddr(h); err == nil {
		hp.ip = ip
		return hp, nil
	}
	if !validDNSName(h) {
		return hp, errors.New("host is neither an IP address nor a DNS name")
	}
	hp.host = strings.ToLower(h)
	return hp, nil
}

func validDNSName(h string) bool {
	if h == "" || len(h) > 253 {
		return false
	}
	for _, label := range strings.Split(h, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
				return false
			}
		}
	}
	return true
}

// SameBody reports whether two advert bodies hold the same JSON value,
// whatever their spacing or key order, so the publish rule compares what the
// store holds with what this node wants and publishes only on a difference.
// A body that is not JSON is never the same.
func SameBody(a, b []byte) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}
