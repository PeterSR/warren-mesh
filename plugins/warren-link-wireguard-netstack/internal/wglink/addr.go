package wglink

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/netip"
	"strings"

	"golang.org/x/crypto/curve25519"
)

// InnerPort is Warren's port inside the private stack.
const InnerPort = 7778

const routePrefix = Program + "-"

// ClampPrivate turns 32 derived bytes into a Curve25519 private key. The
// input is not changed.
func ClampPrivate(okm []byte) ([32]byte, error) {
	var k [32]byte
	if len(okm) != 32 {
		return k, errors.New("derived key is not 32 bytes")
	}
	copy(k[:], okm)
	k[0] &= 248
	k[31] &= 127
	k[31] |= 64
	return k, nil
}

// PublicKey is the X25519 public key of a clamped private key.
func PublicKey(priv [32]byte) ([32]byte, error) {
	var pub [32]byte
	b, err := curve25519.X25519(priv[:], curve25519.Basepoint)
	if err != nil {
		return pub, err
	}
	copy(pub[:], b)
	return pub, nil
}

// DecodeKey reads a WireGuard public key written as 64 lowercase hex
// characters. An all-zero key is refused.
func DecodeKey(s string) ([32]byte, error) {
	var k [32]byte
	if len(s) != 64 || s != strings.ToLower(s) {
		return k, errors.New("key is not 64 lowercase hex characters")
	}
	if _, err := hex.Decode(k[:], []byte(s)); err != nil {
		return k, errors.New("key is not 64 lowercase hex characters")
	}
	if k == ([32]byte{}) {
		return k, errors.New("key is all zero")
	}
	return k, nil
}

// ValidKey reports whether s is a usable public key in hex.
func ValidKey(s string) bool {
	_, err := DecodeKey(s)
	return err == nil
}

// Prefix is the mesh's private /48: fd followed by the first 40 bits of
// SHA-256("warren-wg-prefix/v1" || mesh id).
func Prefix(meshID string) netip.Prefix {
	h := sha256.Sum256([]byte("warren-wg-prefix/v1" + meshID))
	var a [16]byte
	a[0] = 0xfd
	copy(a[1:6], h[:5])
	return netip.PrefixFrom(netip.AddrFrom16(a), 48)
}

// TunnelAddr is the tunnel address of a public key: the prefix followed by
// the first 80 bits of SHA-256("warren-wg-addr/v1" || the 32 key bytes).
func TunnelAddr(prefix netip.Prefix, pub [32]byte) netip.Addr {
	h := sha256.Sum256(append([]byte("warren-wg-addr/v1"), pub[:]...))
	a := prefix.Addr().As16()
	copy(a[6:], h[:10])
	return netip.AddrFrom16(a)
}

// RouteAddress is the Warren route address of a key in hex.
func RouteAddress(keyHex string) string { return routePrefix + keyHex }

// ParseRouteAddress is the inverse of RouteAddress. It accepts only a valid
// key in hex and nothing around it.
func ParseRouteAddress(addr string) (keyHex string, ok bool) {
	keyHex, found := strings.CutPrefix(addr, routePrefix)
	if !found || !ValidKey(keyHex) {
		return "", false
	}
	return keyHex, true
}

// Self is what the plan needs to know about this node.
type Self struct {
	Node   string       // node key as Warren writes it
	Key    string       // WireGuard public key, hex
	Prefix netip.Prefix // the mesh's tunnel /48
}

// NewSelf builds Self from the mesh id, the node key and the 32 bytes Warren
// derived for the purpose "wireguard". It also returns the clamped private
// key, ready for the device.
func NewSelf(meshID, node string, okm []byte) (Self, [32]byte, error) {
	priv, err := ClampPrivate(okm)
	if err != nil {
		return Self{}, priv, err
	}
	pub, err := PublicKey(priv)
	if err != nil {
		return Self{}, priv, err
	}
	return Self{Node: node, Key: hex.EncodeToString(pub[:]), Prefix: Prefix(meshID)}, priv, nil
}

// Addr is this node's own tunnel address.
func (s Self) Addr() netip.Addr {
	k, err := DecodeKey(s.Key)
	if err != nil {
		return netip.Addr{}
	}
	return TunnelAddr(s.Prefix, k)
}
