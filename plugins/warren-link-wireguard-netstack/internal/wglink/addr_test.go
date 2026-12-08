package wglink

import (
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
)

// The vector of the design, section 4.1.
const (
	vecMesh   = "abcdefghijklmnopqrstuvwxyz234567"
	vecOKM    = "21bb5f677287f1936c5402481a572cf8fc44ee25188a996436b1a5c66f8a41fa"
	vecPriv   = "20bb5f677287f1936c5402481a572cf8fc44ee25188a996436b1a5c66f8a417a"
	vecPub    = "b251e351f1cda3b47c3a1fb71677d956beb3f2c6e604e2ac084bd8484d3b9b5b"
	vecPrefix = "fd05:5df1:1e1::/48"
	vecAddr   = "fd05:5df1:1e1:4514:d32e:707d:54a0:41ee"
)

func TestVector(t *testing.T) {
	okm, _ := hex.DecodeString(vecOKM)
	self, priv, err := NewSelf(vecMesh, "ed25519:me", okm)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(priv[:]); got != vecPriv {
		t.Errorf("private key %s, want %s", got, vecPriv)
	}
	if self.Key != vecPub {
		t.Errorf("public key %s, want %s", self.Key, vecPub)
	}
	if got := self.Prefix.String(); got != vecPrefix {
		t.Errorf("prefix %s, want %s", got, vecPrefix)
	}
	if got := self.Addr(); got != netip.MustParseAddr(vecAddr) {
		t.Errorf("address %s, want %s", got, vecAddr)
	}
	if !self.Prefix.Contains(self.Addr()) {
		t.Error("the tunnel address is outside the prefix")
	}
	if okm[0] != 0x21 {
		t.Error("NewSelf changed its input")
	}
}

func TestClampPrivateLength(t *testing.T) {
	for _, n := range []int{0, 31, 33} {
		if _, err := ClampPrivate(make([]byte, n)); err == nil {
			t.Errorf("%d bytes accepted", n)
		}
	}
	if _, _, err := NewSelf(vecMesh, "n", make([]byte, 5)); err == nil {
		t.Error("NewSelf accepted 5 bytes")
	}
}

func TestClampBits(t *testing.T) {
	zero, _ := ClampPrivate(make([]byte, 32))
	ones := make([]byte, 32)
	for i := range ones {
		ones[i] = 0xff
	}
	full, _ := ClampPrivate(ones)
	// Low three bits of byte 0 cleared, bit 255 cleared, bit 254 set.
	if zero[0] != 0x00 || zero[31] != 0x40 || full[0] != 0xf8 || full[31] != 0x7f {
		t.Errorf("zero gives %02x..%02x, ones give %02x..%02x", zero[0], zero[31], full[0], full[31])
	}
	for i := 1; i < 31; i++ {
		if zero[i] != 0 || full[i] != 0xff {
			t.Fatalf("byte %d changed", i)
		}
	}
}

func TestPrefixAndAddrDiffer(t *testing.T) {
	if Prefix("a") == Prefix("b") {
		t.Error("two meshes share a prefix")
	}
	p := Prefix(vecMesh)
	var k1, k2 [32]byte
	k1[0], k2[0] = 1, 2
	if TunnelAddr(p, k1) == TunnelAddr(p, k2) {
		t.Error("two keys share an address")
	}
	a1, a2 := TunnelAddr(p, k1), TunnelAddr(p, k1)
	if Prefix(vecMesh) != p || a1 != a2 {
		t.Error("derivation is not stable")
	}
}

func TestKeyValidation(t *testing.T) {
	tests := []struct {
		name, key string
		ok        bool
	}{
		{"valid", vecPub, true},
		{"upper case", strings.ToUpper(vecPub), false},
		{"short", vecPub[:62], false},
		{"long", vecPub + "00", false},
		{"not hex", strings.Repeat("g", 64), false},
		{"all zero", strings.Repeat("0", 64), false},
		{"empty", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ValidKey(tc.key); got != tc.ok {
				t.Errorf("ValidKey = %v", got)
			}
		})
	}
}

func TestRouteAddress(t *testing.T) {
	a := RouteAddress(vecPub)
	if len(a) != 83 || a != "wireguard-netstack-"+vecPub {
		t.Fatalf("address %q", a)
	}
	if k, ok := ParseRouteAddress(a); !ok || k != vecPub {
		t.Errorf("round trip gave %q, %v", k, ok)
	}
	for _, bad := range []string{"", vecPub, "wireguard-tun-" + vecPub, a + "0", a + " ", a[:len(a)-1],
		"wireguard-netstack-" + strings.ToUpper(vecPub), "wireguard-netstack-" + strings.Repeat("0", 64)} {
		if _, ok := ParseRouteAddress(bad); ok {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestSelfAddrBadKey(t *testing.T) {
	if (Self{Key: "x"}).Addr().IsValid() {
		t.Error("a bad key has an address")
	}
}
