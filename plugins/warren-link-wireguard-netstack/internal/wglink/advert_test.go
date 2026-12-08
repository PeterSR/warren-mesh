package wglink

import (
	"errors"
	"net/netip"
	"reflect"
	"strings"
	"testing"
)

var testCheck = AddrCheck{Tunnel: Prefix(vecMesh)}

func body(wg string) []byte { return []byte(`{"state":"up","detail":"x","wg":` + wg + `}`) }

func TestEncodeCanonical(t *testing.T) {
	got, err := EncodeBody(vecPub, "laptop", []Candidate{
		{"home.example.org:51900", KindConfig}, {"[2001:db8::20]:7782", KindLocal}, {"192.168.1.20:7782", KindLocal}})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"state":"up","detail":"wireguard-netstack v1","wg":{"v":1,"key":"` + vecPub + `","name":"laptop","transport":"netstack",` +
		`"candidates":[{"addr":"home.example.org:51900","kind":"config"},{"addr":"[2001:db8::20]:7782","kind":"local"},{"addr":"192.168.1.20:7782","kind":"local"}]}}`
	if string(got) != want {
		t.Errorf("body\n%s\nwant\n%s", got, want)
	}
	again, _ := EncodeBody(vecPub, "laptop", []Candidate{
		{"home.example.org:51900", KindConfig}, {"[2001:db8::20]:7782", KindLocal}, {"192.168.1.20:7782", KindLocal}})
	if string(again) != string(got) {
		t.Error("encoding is not stable")
	}
	none, _ := EncodeBody(vecPub, "", nil)
	if !strings.Contains(string(none), `"candidates":[]`) {
		t.Errorf("no candidates encodes as %s", none)
	}
}

func TestEncodeRefuses(t *testing.T) {
	nine := make([]Candidate, 9)
	for i := range nine {
		nine[i] = Candidate{"192.168.1.1:1", KindLocal}
	}
	tests := []struct {
		name, key, nm string
		c             []Candidate
	}{
		{"bad key", "x", "n", nil},
		{"long name", vecPub, strings.Repeat("a", 64), nil},
		{"control name", vecPub, "a\nb", nil},
		{"nine candidates", vecPub, "n", nine},
		{"bad candidate", vecPub, "n", []Candidate{{"nohost", KindLocal}}},
	}
	for _, tc := range tests {
		if _, err := EncodeBody(tc.key, tc.nm, tc.c); err == nil {
			t.Errorf("%s accepted", tc.name)
		}
	}
}

func TestParseRoundTrip(t *testing.T) {
	in := []Candidate{{"home.example.org:51900", KindConfig}, {"[2001:db8::20]:7782", KindLocal}, {"192.168.1.20:7782", KindLocal}}
	b, _ := EncodeBody(vecPub, "laptop", in)
	ad, err := ParseBody("ed25519:n", b, testCheck)
	if err != nil {
		t.Fatal(err)
	}
	want := Advert{Node: "ed25519:n", Key: vecPub, Name: "laptop", Candidates: in}
	if !reflect.DeepEqual(ad, want) {
		t.Errorf("got %+v", ad)
	}
}

func TestParseLimits(t *testing.T) {
	cand := func(n int) string {
		var parts []string
		for i := 0; i < n; i++ {
			parts = append(parts, `{"addr":"192.168.1.1:7782","kind":"local"}`)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	// A zoned literal is the one host that can pass for 270 bytes: names stop at 253.
	pad := func(total int) string { // an addr of exactly total bytes
		head, tail := "[2001:db8::1%", "]:1"
		return head + strings.Repeat("x", total-len(head)-len(tail)) + tail
	}
	long := pad(MaxAddrLen + 1)
	k := `"key":"` + vecPub + `"`
	tests := []struct {
		name, wg string
		raw      string
	}{
		{name: "key short", wg: `{"v":1,"key":"` + vecPub[:63] + `"}`},
		{name: "key upper", wg: `{"v":1,"key":"` + strings.ToUpper(vecPub) + `"}`},
		{name: "key zero", wg: `{"v":1,"key":"` + strings.Repeat("0", 64) + `"}`},
		{name: "key missing", wg: `{"v":1}`},
		{name: "name too long", wg: `{"v":1,` + k + `,"name":"` + strings.Repeat("a", 64) + `"}`},
		{name: "name control", wg: `{"v":1,` + k + `,"name":"a\u0007b"}`},
		{name: "nine candidates", wg: `{"v":1,` + k + `,"candidates":` + cand(9) + `}`},
		{name: "addr too long", wg: `{"v":1,` + k + `,"candidates":[{"addr":"` + long + `","kind":"local"}]}`},
		{name: "addr no port", wg: `{"v":1,` + k + `,"candidates":[{"addr":"1.2.3.4","kind":"local"}]}`},
		{name: "port zero", wg: `{"v":1,` + k + `,"candidates":[{"addr":"1.2.3.4:0","kind":"local"}]}`},
		{name: "port high", wg: `{"v":1,` + k + `,"candidates":[{"addr":"1.2.3.4:65536","kind":"local"}]}`},
		{name: "port padded", wg: `{"v":1,` + k + `,"candidates":[{"addr":"1.2.3.4:07782","kind":"local"}]}`},
		{name: "host junk", wg: `{"v":1,` + k + `,"candidates":[{"addr":"a b:1","kind":"local"}]}`},
		{name: "candidates type", wg: `{"v":1,` + k + `,"candidates":"x"}`},
		{name: "no wg", raw: `{"state":"up"}`},
		{name: "v missing", wg: `{` + k + `}`},
		{name: "not json", raw: `{`},
		{name: "too big", raw: `{"x":"` + strings.Repeat("a", 9000) + `","wg":{"v":1,"key":"` + vecPub + `"}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)
			if tc.raw == "" {
				raw = body(tc.wg)
			}
			_, err := ParseBody("n", raw, testCheck)
			if err == nil || errors.Is(err, ErrVersion) {
				t.Errorf("error %v", err)
			}
		})
	}
	// An addr of exactly 270 bytes is within the limit (the zoned literal is then dropped by the address check).
	if ad, err := ParseBody("n", body(`{"v":1,`+k+`,"candidates":[{"addr":"`+pad(MaxAddrLen)+`","kind":"local"}]}`), testCheck); err != nil || len(ad.Candidates) != 0 {
		t.Errorf("270 byte addr: %+v, %v", ad, err)
	}
	// Eight candidates and a 63 byte name are within the limits.
	if _, err := ParseBody("n", body(`{"v":1,`+k+`,"name":"`+strings.Repeat("a", 63)+`","candidates":`+cand(8)+`}`), testCheck); err != nil {
		t.Errorf("limits refused: %v", err)
	}
}

func TestParseVersion(t *testing.T) {
	for _, v := range []string{"2", "0", "1.5", "1e0", `"1"`} {
		_, err := ParseBody("n", body(`{"v":`+v+`,"key":"`+vecPub+`"}`), testCheck)
		if !errors.Is(err, ErrVersion) {
			t.Errorf("v %s: %v", v, err)
		}
	}
}

func TestParseIgnoresUnknown(t *testing.T) {
	wg := `{"v":1,"key":"` + vecPub + `","future":{"a":1},"candidates":[
		{"addr":"192.168.1.2:1","kind":"observed","extra":true},
		{"addr":"192.168.1.3:1","kind":"local","extra":true},
		{"addr":"192.168.1.4:1","kind":"relay"}]}`
	for _, outer := range []string{`{"state":"up","detail":"x","wg":` + wg + `}`, `{"state":"down","detail":"other","unknown":1,"wg":` + wg + `}`, `{"wg":` + wg + `}`} {
		ad, err := ParseBody("n", []byte(outer), testCheck)
		if err != nil {
			t.Fatal(err)
		}
		if len(ad.Candidates) != 1 || ad.Candidates[0].Addr != "192.168.1.3:1" {
			t.Errorf("candidates %+v", ad.Candidates)
		}
	}
}

func TestAddressCheck(t *testing.T) {
	tun := testCheck.Tunnel.Addr().Next().String()
	tests := []struct {
		addr     string
		loopback bool
		ok       bool
	}{
		{"192.168.1.20", false, true},
		{"203.0.113.9", false, true},
		{"2001:db8::1", false, true},
		{"fd00::1", false, true},
		{"0.0.0.0", false, false},
		{"::", false, false},
		{"::ffff:0.0.0.0", false, false},
		{"224.0.0.1", false, false},
		{"::ffff:224.0.0.1", false, false},
		{"ff02::1", false, false},
		{"255.255.255.255", false, false},
		{"::ffff:255.255.255.255", false, false},
		{"169.254.1.1", false, false},
		{"fe80::1", false, false},
		{"fe80::1%eth0", false, false},
		{"2001:db8::1%x", false, false},
		{"127.0.0.1", false, false},
		{"::1", false, false},
		{"::ffff:127.0.0.1", false, false},
		{"127.0.0.1", true, true},
		{"::1", true, true},
		{"::ffff:127.0.0.1", true, true},
		{"::ffff:192.168.1.1", false, true},
		{tun, false, false},
		{"fd05:5df1:1e1:ffff::1", true, false},
		{"fd05:5df1:1e2::1", false, true},
	}
	for _, tc := range tests {
		a := netip.MustParseAddr(tc.addr)
		c := AddrCheck{Tunnel: testCheck.Tunnel, AllowLoopback: tc.loopback}
		if got := c.Allowed(a); got != tc.ok {
			t.Errorf("%s (loopback %v): %v", tc.addr, tc.loopback, got)
		}
	}
	if testCheck.Allowed(netip.Addr{}) {
		t.Error("the zero address passes")
	}
	if !(AddrCheck{}).Allowed(netip.MustParseAddr("fd05:5df1:1e1::1")) {
		t.Error("with no tunnel set, nothing is inside it")
	}
}

func TestParseDropsBadLiterals(t *testing.T) {
	wg := `{"v":1,"key":"` + vecPub + `","candidates":[
		{"addr":"127.0.0.1:1","kind":"local"},
		{"addr":"[::ffff:127.0.0.1]:2","kind":"local"},
		{"addr":"[::ffff:224.0.0.1]:3","kind":"local"},
		{"addr":"[fd05:5df1:1e1::5]:4","kind":"local"},
		{"addr":"[fe80::1%25eth0]:5","kind":"local"},
		{"addr":"0.0.0.0:6","kind":"local"},
		{"addr":"Host.Example.org:7","kind":"config"},
		{"addr":"10.0.0.1:8","kind":"local"}]}`
	ad, err := ParseBody("n", body(wg), testCheck)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range ad.Candidates {
		got = append(got, c.Addr)
	}
	if want := []string{"Host.Example.org:7", "10.0.0.1:8"}; !reflect.DeepEqual(got, want) {
		t.Errorf("kept %q", got)
	}
	loop := AddrCheck{Tunnel: testCheck.Tunnel, AllowLoopback: true}
	ad, _ = ParseBody("n", body(wg), loop)
	if len(ad.Candidates) != 4 {
		t.Errorf("with loopback allowed kept %d", len(ad.Candidates))
	}
}

func TestSplitHostPort(t *testing.T) {
	hp, err := splitHostPort("Home.Example.ORG:51900")
	if err != nil || hp.host != "home.example.org" || hp.port != 51900 || hp.ip.IsValid() {
		t.Errorf("%+v %v", hp, err)
	}
	hp, err = splitHostPort("[2001:db8::1]:1")
	if err != nil || hp.ip != netip.MustParseAddr("2001:db8::1") || hp.host != "" {
		t.Errorf("%+v %v", hp, err)
	}
	for _, bad := range []string{"", ":1", "a:", "a:b", "[::1]", "a:1:2", "-a.b:1", "a..b:1", "a.b-:1", "a$b:1", strings.Repeat("a", 64) + ".b:1"} {
		if _, err := splitHostPort(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestSanitizeName(t *testing.T) {
	tests := []struct{ in, want string }{
		{"laptop", "laptop"},
		{"a\x00b\n", "ab"},
		{strings.Repeat("a", 70), strings.Repeat("a", 63)},
		{strings.Repeat("a", 62) + "é", strings.Repeat("a", 62)},
		{"\xff\xfe", ""},
	}
	for _, tc := range tests {
		if got := SanitizeName(tc.in); got != tc.want {
			t.Errorf("%q: %q", tc.in, got)
		}
	}
}

func TestSameBody(t *testing.T) {
	want, _ := EncodeBody(vecPub, "laptop", []Candidate{{"192.168.1.20:7782", KindLocal}})
	reordered := `{ "wg": {"candidates":[{"kind":"local","addr":"192.168.1.20:7782"}],"name":"laptop","key":"` + vecPub +
		`","transport":"netstack","v":1}, "detail":"wireguard-netstack v1", "state":"up"}`
	other, _ := EncodeBody(vecPub, "laptop", []Candidate{{"192.168.1.21:7782", KindLocal}})
	tests := []struct {
		name string
		a, b []byte
		same bool
	}{
		{"identical", want, want, true},
		{"reordered and spaced", want, []byte(reordered), true},
		{"different candidate", want, other, false},
		{"not json", want, []byte("{"), false},
		{"both not json", []byte("{"), []byte("{"), false},
	}
	for _, tc := range tests {
		if got := SameBody(tc.a, tc.b); got != tc.same {
			t.Errorf("%s: %v", tc.name, got)
		}
	}
}

func TestParseUnknownKindsAreSkippedUnread(t *testing.T) {
	k := `"key":"` + vecPub + `"`
	local := `{"addr":"192.168.1.1:7782","kind":"local"}`
	tests := []struct {
		name, cands string
		want        int
	}{
		{"relay with a node key as addr", `[` + local + `,{"addr":"ed25519:abc","kind":"relay"}]`, 1},
		{"relay with an object addr", `[` + local + `,{"addr":{"via":"x"},"kind":"relay"}]`, 1},
		{"kind not a string", `[` + local + `,{"addr":"x","kind":7}]`, 1},
		{"entry not an object", `[` + local + `,"text",5,null]`, 1},
		{"eight known plus one observed", `[` + strings.Repeat(local+",", 8) + `{"addr":"1.2.3.4:5","kind":"observed"}]`, 8},
		{"eight known plus many unknown", `[` + strings.Repeat(local+",", 8) + strings.Repeat(`{"addr":"","kind":"observed"},`, 23) + `{"kind":"x"}]`, 8},
		{"unknown kind without addr", `[{"kind":"observed"}]`, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ad, err := ParseBody("n", body(`{"v":1,`+k+`,"candidates":`+tc.cands+`}`), testCheck)
			if err != nil || len(ad.Candidates) != tc.want {
				t.Errorf("%d candidates, %v", len(ad.Candidates), err)
			}
		})
	}
	// Known kinds stay capped at 8, and the raw entries at 32.
	for name, cands := range map[string]string{
		"nine known":        `[` + strings.Repeat(local+",", 8) + local + `]`,
		"33 entries":        `[` + strings.Repeat(`{"kind":"observed"},`, 32) + `{"kind":"observed"}]`,
		"known addr is bad": `[{"addr":"nohost","kind":"local"}]`,
		"known addr type":   `[{"addr":5,"kind":"local"}]`,
	} {
		if _, err := ParseBody("n", body(`{"v":1,`+k+`,"candidates":`+cands+`}`), testCheck); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := ParseBody("n", body(`{"v":1,`+k+`,"candidates":[`+strings.Repeat(`{"kind":"observed"},`, 31)+`{"kind":"observed"}]}`), testCheck); err != nil {
		t.Errorf("32 raw entries refused: %v", err)
	}
}

func TestParseNeedsTunnelPrefix(t *testing.T) {
	if _, err := ParseBody("n", body(`{"v":1,"key":"`+vecPub+`"}`), AddrCheck{}); err == nil {
		t.Error("an address check with no tunnel prefix was accepted")
	}
	if (AddrCheck{AllowLoopback: true}).Valid() || !testCheck.Valid() ||
		(AddrCheck{Tunnel: netip.MustParsePrefix("fd00::/64")}).Valid() || (AddrCheck{Tunnel: netip.MustParsePrefix("fd00::/8")}).Valid() {
		t.Error("Valid")
	}
}
