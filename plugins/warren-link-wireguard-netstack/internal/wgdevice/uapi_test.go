package wgdevice

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

func TestParseState(t *testing.T) {
	k1, k2 := key(1), key(2)
	ipc := "private_key=" + strings.Repeat("ab", 32) + "\nlisten_port=7782\n" +
		"public_key=" + k1 + "\nendpoint=192.0.2.1:7782\nlast_handshake_time_sec=1765000000\nlast_handshake_time_nsec=5\ntx_bytes=1\n" +
		"public_key=" + k2 + "\nendpoint=set:" + k2 + "\nlast_handshake_time_sec=0\nlast_handshake_time_nsec=0\n"
	st, err := ParseState(ipc)
	if err != nil {
		t.Fatal(err)
	}
	if st.ListenPort != 7782 || len(st.Peers) != 2 {
		t.Fatalf("%+v", st)
	}
	if got := st.Peers[k1]; !got.Handshake.Equal(time.Unix(1765000000, 5)) {
		t.Errorf("handshake %v", got.Handshake)
	}
	if ap, ok := st.Peers[k1].Concrete(); !ok || ap != netip.MustParseAddrPort("192.0.2.1:7782") {
		t.Errorf("concrete %v %v", ap, ok)
	}
	if st.Peers[k2].Handshake != (time.Time{}) {
		t.Error("a zero handshake is not the zero time")
	}
	if _, ok := st.Peers[k2].Concrete(); ok {
		t.Error("a set endpoint is not concrete")
	}
	if _, err := ParseState("public_key=zz\n"); err == nil {
		t.Error("a bad key was accepted")
	}
	if _, err := ParseState("public_key=" + k1 + "\nlast_handshake_time_sec=x\n"); err == nil {
		t.Error("a bad number was accepted")
	}
}

func TestTextsAreBuiltOnlyFromValidatedValues(t *testing.T) {
	p := wglink.Peer{Key: key(3), Addr: netip.MustParseAddr("fd05:5df1:1e1:4514:d32e:707d:54a0:41ee")}
	got, err := AddPeerText(p, 25)
	if err != nil {
		t.Fatal(err)
	}
	want := "public_key=" + key(3) + "\nendpoint=set:" + key(3) + "\npersistent_keepalive_interval=25\nreplace_allowed_ips=true\nallowed_ip=fd05:5df1:1e1:4514:d32e:707d:54a0:41ee/128\n"
	if got != want {
		t.Errorf("got\n%s", got)
	}
	bad := p
	bad.Key = key(3)[:63] + "\nremove=true"
	if _, err := AddPeerText(bad, 25); err == nil {
		t.Error("a key with a newline was written")
	}
	if _, err := AddPeerText(p, -1); err == nil {
		t.Error("a negative keepalive was written")
	}
	bad = p
	bad.Addr = p.Addr.WithZone("eth0")
	if _, err := AddPeerText(bad, 25); err == nil {
		t.Error("a zoned address was written")
	}
	bad = p
	bad.Addr = netip.Addr{}
	if _, err := AddPeerText(bad, 25); err == nil {
		t.Error("no address was written")
	}
	for _, f := range []func(string) (string, error){ResetText, RemoveText} {
		if _, err := f("x\nlisten_port=1"); err == nil {
			t.Error("a bad key was written")
		}
		if s, err := f(key(4)); err != nil || !strings.HasPrefix(s, "public_key="+key(4)+"\n") {
			t.Errorf("%q %v", s, err)
		}
	}
}
