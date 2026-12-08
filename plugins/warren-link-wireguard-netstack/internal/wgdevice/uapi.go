// Package wgdevice applies the WireGuard link's plan to a wireguard-go device
// (wg-link design 5.9). The decisions are in manager.go and take no clock and
// no device; uapi.go builds and reads the device's text protocol; device.go is
// the thin shell over wireguard-go and the netstack.
package wgdevice

import (
	"bufio"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgbind"
	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

// PeerInfo is what the device says about one peer.
type PeerInfo struct {
	Key       string
	Handshake time.Time // zero until a handshake completed
	Endpoint  string    // as the device shows it: "set:<hex>", "ip:port" or ""
}

// Concrete is the endpoint when it is a real address (WireGuard learned or was
// given one), not a candidate set.
func (p PeerInfo) Concrete() (netip.AddrPort, bool) {
	ap, err := netip.ParseAddrPort(p.Endpoint)
	if err != nil {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), true
}

// State is the device state the plugin reads.
type State struct {
	ListenPort uint16
	Peers      map[string]PeerInfo
}

// ParseState reads the text of the device's get operation.
func ParseState(ipc string) (State, error) {
	st := State{Peers: map[string]PeerInfo{}}
	var cur *PeerInfo
	var sec, nsec int64
	flush := func() {
		if cur != nil {
			if sec != 0 || nsec != 0 {
				cur.Handshake = time.Unix(sec, nsec)
			}
			st.Peers[cur.Key] = *cur
		}
		cur, sec, nsec = nil, 0, 0
	}
	sc := bufio.NewScanner(strings.NewReader(ipc))
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), "=")
		if !ok {
			continue
		}
		var err error
		switch k {
		case "listen_port":
			var p uint64
			if p, err = strconv.ParseUint(v, 10, 16); err == nil {
				st.ListenPort = uint16(p)
			}
		case "public_key":
			flush()
			if !wglink.ValidKey(v) {
				return State{}, fmt.Errorf("device state: bad peer key %q", v)
			}
			cur = &PeerInfo{Key: v}
		case "endpoint":
			if cur != nil {
				cur.Endpoint = v
			}
		case "last_handshake_time_sec":
			if cur != nil {
				sec, err = strconv.ParseInt(v, 10, 64)
			}
		case "last_handshake_time_nsec":
			if cur != nil {
				nsec, err = strconv.ParseInt(v, 10, 64)
			}
		}
		if err != nil {
			return State{}, fmt.Errorf("device state: %s: %w", k, err)
		}
	}
	flush()
	return st, sc.Err()
}

// Only validated keys, netip-formatted addresses and integers are ever
// written into the device's text protocol: no advert string reaches it.

func checkKey(key string) error {
	if !wglink.ValidKey(key) {
		return errors.New("wgdevice: not a valid peer key")
	}
	return nil
}

// AddPeerText adds a peer whose endpoint is its candidate set and that may
// use its own tunnel address and nothing else.
func AddPeerText(p wglink.Peer, keepalive int) (string, error) {
	if err := checkKey(p.Key); err != nil {
		return "", err
	}
	if !p.Addr.IsValid() || !p.Addr.Is6() || p.Addr.Zone() != "" || keepalive < 0 || keepalive > wglink.MaxKeepalive {
		return "", errors.New("wgdevice: bad peer address or keepalive")
	}
	return fmt.Sprintf("public_key=%s\nendpoint=%s%s\npersistent_keepalive_interval=%d\nreplace_allowed_ips=true\nallowed_ip=%s/128\n",
		p.Key, wgbind.SetPrefix, p.Key, keepalive, p.Addr), nil
}

// ResetText puts a peer's endpoint back to its candidate set, so the next
// initiation fans out.
func ResetText(key string) (string, error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	return fmt.Sprintf("public_key=%s\nendpoint=%s%s\n", key, wgbind.SetPrefix, key), nil
}

// RemoveText removes a peer.
func RemoveText(key string) (string, error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	return fmt.Sprintf("public_key=%s\nremove=true\n", key), nil
}
