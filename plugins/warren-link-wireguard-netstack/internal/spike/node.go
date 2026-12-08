package spike

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/netip"
	"strings"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgbind"
	"golang.org/x/crypto/curve25519"
	"golang.zx2c4.com/wireguard/device"
	"golang.zx2c4.com/wireguard/tun/netstack"
)

// MTU of the netstack interface.
const MTU = 1420

// Node is one WireGuard device over a netstack.
type Node struct {
	Dev  *device.Device
	Net  *netstack.Net
	Bind *wgbind.Bind
	Addr netip.Addr
	// Public is the hex of the device's public key.
	Public string
	priv   string
}

// NewNode starts a device that owns addr inside its own netstack and listens
// on a UDP port the system picks.
func NewNode(addr netip.Addr) (*Node, error) {
	var sk [32]byte
	if _, err := rand.Read(sk[:]); err != nil {
		return nil, err
	}
	pk, err := curve25519.X25519(sk[:], curve25519.Basepoint)
	if err != nil {
		return nil, err
	}
	tun, tnet, err := netstack.CreateNetTUN([]netip.Addr{addr}, nil, MTU)
	if err != nil {
		return nil, err
	}
	bind := wgbind.New()
	dev := device.NewDevice(tun, bind, device.NewLogger(device.LogLevelError, ""))
	n := &Node{Dev: dev, Net: tnet, Bind: bind, Addr: addr, Public: hex.EncodeToString(pk), priv: hex.EncodeToString(sk[:])}
	if err := dev.IpcSet("private_key=" + n.priv + "\nlisten_port=0\n"); err != nil {
		dev.Close()
		return nil, err
	}
	if err := dev.Up(); err != nil {
		dev.Close()
		return nil, err
	}
	return n, nil
}

// Close stops the device.
func (n *Node) Close() { n.Dev.Close() }

// AddPeer adds a peer that may use the peer's tunnel address, with the given
// endpoint ("", an address, or "set:<hex>").
func (n *Node) AddPeer(peer *Node, endpoint string) error {
	var sb strings.Builder
	fmt.Fprintf(&sb, "public_key=%s\nreplace_allowed_ips=true\nallowed_ip=%s/32\n", peer.Public, peer.Addr)
	if endpoint != "" {
		fmt.Fprintf(&sb, "endpoint=%s\n", endpoint)
	}
	return n.Dev.IpcSet(sb.String())
}

// ListenPort is the UDP port the device listens on.
func (n *Node) ListenPort() (uint16, error) {
	v, err := n.get("listen_port")
	if err != nil {
		return 0, err
	}
	var p uint16
	_, err = fmt.Sscanf(v, "%d", &p)
	return p, err
}

// PeerEndpoint is the endpoint the device holds for the peer, as the UAPI
// shows it ("" when it has none).
func (n *Node) PeerEndpoint(peer *Node) (string, error) {
	s, err := n.Dev.IpcGet()
	if err != nil {
		return "", err
	}
	in := false
	for _, line := range strings.Split(s, "\n") {
		k, v, _ := strings.Cut(line, "=")
		switch {
		case k == "public_key":
			in = v == peer.Public
		case in && k == "endpoint":
			return v, nil
		}
	}
	return "", nil
}

func (n *Node) get(key string) (string, error) {
	s, err := n.Dev.IpcGet()
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(s, "\n") {
		if k, v, ok := strings.Cut(line, "="); ok && k == key {
			return v, nil
		}
	}
	return "", fmt.Errorf("spike: no %s in the device state", key)
}
