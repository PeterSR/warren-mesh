package wglink

import (
	"fmt"
	"net/netip"
	"reflect"
	"testing"
)

func ia(s string) IfAddr { return IfAddr{Addr: netip.MustParseAddr(s)} }

func addrsOf(cs []Candidate) []string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Kind+" "+c.Addr)
	}
	return out
}

func TestLocalCandidates(t *testing.T) {
	temp := IfAddr{Addr: netip.MustParseAddr("2001:db8::1"), Temporary: true}
	tests := []struct {
		name string
		ep   []string
		auto bool
		ifs  []Iface
		want []string
	}{
		{name: "nothing", auto: true},
		{name: "config only when auto is off", ep: []string{"home.example.org:51900", "203.0.113.1:1"}, auto: false,
			ifs:  []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("192.168.1.20")}}},
			want: []string{"config home.example.org:51900", "config 203.0.113.1:1"}},
		{name: "order: config, ipv6, ipv4", ep: []string{"home.example.org:51900"}, auto: true,
			ifs: []Iface{
				{Name: "eth0", Up: true, Addrs: []IfAddr{ia("192.168.1.20"), ia("10.0.0.5"), ia("2001:db8::20")}},
				{Name: "wlan0", Up: true, Addrs: []IfAddr{ia("192.168.1.21"), ia("2001:db8::5")}},
			},
			want: []string{"config home.example.org:51900", "local [2001:db8::5]:7782", "local [2001:db8::20]:7782",
				"local 10.0.0.5:7782", "local 192.168.1.20:7782", "local 192.168.1.21:7782"}},
		{name: "down, loopback, point to point", auto: true,
			ifs: []Iface{
				{Name: "eth0", Up: false, Addrs: []IfAddr{ia("192.168.1.1")}},
				{Name: "lo", Up: true, Loopback: true, Addrs: []IfAddr{ia("127.0.0.1")}},
				{Name: "ppp0", Up: true, PointToPoint: true, Addrs: []IfAddr{ia("192.168.1.2")}},
				{Name: "eth1", Up: true, Addrs: []IfAddr{ia("192.168.1.3")}},
			},
			want: []string{"local 192.168.1.3:7782"}},
		{name: "skipped names", auto: true,
			ifs: []Iface{
				{Name: "docker0", Up: true, Addrs: []IfAddr{ia("172.17.0.1")}},
				{Name: "br-1a2b", Up: true, Addrs: []IfAddr{ia("172.18.0.1")}},
				{Name: "veth123", Up: true, Addrs: []IfAddr{ia("10.1.0.1")}},
				{Name: "virbr0", Up: true, Addrs: []IfAddr{ia("192.168.122.1")}},
				{Name: "tailscale0", Up: true, Addrs: []IfAddr{ia("10.2.0.1")}},
				{Name: "utun3", Up: true, Addrs: []IfAddr{ia("10.3.0.1")}},
				{Name: "wg0", Up: true, Addrs: []IfAddr{ia("10.4.0.1")}},
				{Name: "wrn0", Up: true, Addrs: []IfAddr{ia("10.5.0.1")}},
				{Name: "zt0", Up: true, Addrs: []IfAddr{ia("10.6.0.1")}},
				{Name: "bridge0", Up: true, Addrs: []IfAddr{ia("10.7.0.1")}},
				{Name: "eth0", Up: true, Addrs: []IfAddr{ia("10.8.0.1")}},
			},
			want: []string{"local 10.7.0.1:7782", "local 10.8.0.1:7782"}},
		{name: "skipped addresses", auto: true,
			ifs: []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{
				ia("169.254.3.3"), ia("100.64.0.1"), ia("100.127.255.254"), ia("100.128.0.1"), ia("127.0.0.2"), ia("0.0.0.0"), ia("224.0.0.1"),
				ia("fe80::1"), ia("::1"), ia("ff02::1"), ia("3fff::1"), ia("4000::1"), ia("::"),
			}}},
			want: []string{"local [3fff::1]:7782", "local 100.128.0.1:7782"}},
		{name: "ipv6: lowest non-temporary global, one per interface", auto: true,
			ifs: []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{
				ia("2001:db8::9"), temp, ia("fd00::7"), ia("2001:db8::3"), ia("fe80::1")}}},
			want: []string{"local [2001:db8::3]:7782"}},
		{name: "ipv6: only temporary gives none", auto: true,
			ifs: []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{temp}}}},
		{name: "ula counts as global", auto: true,
			ifs:  []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("fd12::1"), ia("fc00::1")}}},
			want: []string{"local [fc00::1]:7782"}},
		{name: "mapped and zoned addresses", auto: true,
			ifs:  []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("::ffff:192.168.1.9"), {Addr: netip.MustParseAddr("fe80::1%eth0")}}}},
			want: []string{"local 192.168.1.9:7782"}},
		{name: "config literal in another spelling is the same address", ep: []string{"[2001:0db8:0:0:0:0:0:3]:7782", "Home.Example.org:1", "HOME.example.org:1"}, auto: true,
			ifs:  []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("2001:db8::3"), ia("192.168.1.9")}}},
			want: []string{"config [2001:0db8:0:0:0:0:0:3]:7782", "config Home.Example.org:1", "local 192.168.1.9:7782"}},
		{name: "mapped config literal equals the ipv4 address", ep: []string{"[::ffff:192.168.1.9]:7782"}, auto: true,
			ifs:  []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("192.168.1.9")}}},
			want: []string{"config [::ffff:192.168.1.9]:7782"}},
		{name: "duplicates across interfaces and config", ep: []string{"192.168.1.9:7782"}, auto: true,
			ifs:  []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("192.168.1.9")}}, {Name: "eth1", Up: true, Addrs: []IfAddr{ia("192.168.1.9")}}},
			want: []string{"config 192.168.1.9:7782"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := addrsOf(LocalCandidates(tc.ep, tc.auto, tc.ifs, 7782))
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got\n%q\nwant\n%q", got, tc.want)
			}
		})
	}
}

func TestLocalCandidatesCapAndPort(t *testing.T) {
	var as []IfAddr
	for i := 1; i <= 12; i++ {
		as = append(as, ia(fmt.Sprintf("192.168.1.%d", i)))
	}
	got := LocalCandidates([]string{"a.example.org:1", "b.example.org:2"}, true, []Iface{{Name: "eth0", Up: true, Addrs: as}}, 51820)
	if len(got) != MaxLocalCandidates {
		t.Fatalf("%d candidates", len(got))
	}
	if got[0].Addr != "a.example.org:1" || got[1].Addr != "b.example.org:2" || got[2].Addr != "192.168.1.1:51820" || got[7].Addr != "192.168.1.6:51820" {
		t.Errorf("got %v", addrsOf(got))
	}
	// The result is a valid advert body.
	if _, err := EncodeBody(vecPub, "n", got); err != nil {
		t.Error(err)
	}
}

func TestLocalCandidatesDoNotChangeInput(t *testing.T) {
	ifs := []Iface{{Name: "eth0", Up: true, Addrs: []IfAddr{ia("192.168.1.2"), ia("192.168.1.1")}}}
	LocalCandidates(nil, true, ifs, 1)
	if ifs[0].Addrs[0].Addr != netip.MustParseAddr("192.168.1.2") {
		t.Error("input reordered")
	}
}
