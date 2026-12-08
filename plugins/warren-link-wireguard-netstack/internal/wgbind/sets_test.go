package wgbind

import (
	"errors"
	"net/netip"
	"slices"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

func ap(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func aps(ss ...string) []netip.AddrPort {
	var out []netip.AddrPort
	for _, s := range ss {
		out = append(out, ap(s))
	}
	return out
}

func TestParseSetName(t *testing.T) {
	for _, c := range []struct {
		in    string
		name  string
		isSet bool
		bad   bool
	}{
		{in: "192.0.2.1:51820"},
		{in: "[2001:db8::1]:1"},
		{in: "", isSet: false},
		{in: "set:abcdef", name: "abcdef", isSet: true},
		{in: "set:ABCDEF09", name: "abcdef09", isSet: true},
		{in: "set:", isSet: true, bad: true},
		{in: "set:xyz", isSet: true, bad: true},
		{in: "set:ab cd", isSet: true, bad: true},
		{in: "set:" + string(make([]byte, 65)), isSet: true, bad: true},
	} {
		name, isSet, err := ParseSetName(c.in)
		if name != c.name || isSet != c.isSet || (err != nil) != c.bad {
			t.Errorf("ParseSetName(%q) = %q %v %v", c.in, name, isSet, err)
		}
	}
	long := "set:" + string(slices.Repeat([]byte("a"), MaxKeyHex))
	if _, _, err := ParseSetName(long); err != nil {
		t.Errorf("a full-length key is refused: %v", err)
	}
}

func TestSetsFullAndQuiet(t *testing.T) {
	s := NewSets()
	if got := s.Targets("aa"); got != nil {
		t.Fatalf("unknown key has targets %v", got)
	}
	full := aps("192.0.2.1:1", "192.0.2.2:2", "[2001:db8::1]:3")
	quiet := full[:1]
	s.Set("aa", full, quiet)
	if got := s.Targets("aa"); !slices.Equal(got, full) {
		t.Fatalf("targets %v, want the full list", got)
	}
	s.UseQuiet("aa", true)
	if got := s.Targets("aa"); !slices.Equal(got, quiet) {
		t.Fatalf("targets %v, want the quiet list", got)
	}
	s.UseQuiet("aa", false)
	if got := s.Targets("aa"); !slices.Equal(got, full) {
		t.Fatalf("targets %v, want the full list again", got)
	}
	s.UseQuiet("nope", true) // no set: nothing happens, nothing is created
	if s.Targets("nope") != nil {
		t.Fatal("UseQuiet created a set")
	}
	s.Delete("aa")
	if s.Targets("aa") != nil {
		t.Fatal("deleted set still has targets")
	}
}

func TestSetsReplaceKeepsQuietChoiceAndCopies(t *testing.T) {
	s := NewSets()
	in := aps("192.0.2.1:1", "192.0.2.2:2")
	s.Set("aa", in, in[:1])
	s.UseQuiet("aa", true)
	in[0] = ap("203.0.113.9:9") // the caller's slice is not shared
	s.Set("aa", aps("192.0.2.3:3", "192.0.2.4:4"), aps("192.0.2.4:4"))
	if got := s.Targets("aa"); !slices.Equal(got, aps("192.0.2.4:4")) {
		t.Fatalf("after replacing, the quiet choice was lost: %v", got)
	}
	s.UseQuiet("aa", false)
	if got := s.Targets("aa"); !slices.Equal(got, aps("192.0.2.3:3", "192.0.2.4:4")) {
		t.Fatalf("full list %v", got)
	}
}

func TestSetsClean(t *testing.T) {
	s := NewSets()
	in := []netip.AddrPort{
		{}, // invalid
		ap("[::ffff:192.0.2.1]:5"),
		ap("192.0.2.1:5"), // the same once unmapped
		ap("192.0.2.1:6"),
	}
	s.Set("aa", in, nil)
	got := s.Targets("aa")
	if want := aps("192.0.2.1:5", "192.0.2.1:6"); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if !got[0].Addr().Is4() {
		t.Fatal("mapped address not unmapped")
	}

	var many []netip.AddrPort
	for i := 1; i <= wglink.MaxPeerCandidates+10; i++ {
		many = append(many, netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(i)}), 1))
	}
	s.Set("bb", many, many)
	if n := len(s.Targets("bb")); n != wglink.MaxPeerCandidates {
		t.Fatalf("%d targets, want the cap %d", n, wglink.MaxPeerCandidates)
	}
	if !slices.Equal(s.Targets("bb"), many[:wglink.MaxPeerCandidates]) {
		t.Fatal("the cap did not keep the first addresses")
	}
}

func TestSetPeer(t *testing.T) {
	s := NewSets()
	s.SetPeer(wglink.Peer{Key: "ab", Candidates: aps("192.0.2.1:1", "192.0.2.2:2"), Quiet: aps("192.0.2.2:2")})
	s.UseQuiet("ab", true)
	if got := s.Targets("ab"); !slices.Equal(got, aps("192.0.2.2:2")) {
		t.Fatalf("got %v", got)
	}
}

func TestFanOut(t *testing.T) {
	boom := errors.New("boom")
	targets := aps("192.0.2.1:1", "192.0.2.2:2", "192.0.2.3:3")

	if err := fanOut(nil, func(netip.AddrPort) error { t.Fatal("sent"); return nil }); !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("empty set: %v", err)
	}

	var seen []netip.AddrPort
	err := fanOut(targets, func(a netip.AddrPort) error { seen = append(seen, a); return nil })
	if err != nil || !slices.Equal(seen, targets) {
		t.Fatalf("all ok: %v, sent to %v", err, seen)
	}

	// The first fails, the rest succeed: every one is still tried, and the
	// whole send succeeds.
	seen = nil
	err = fanOut(targets, func(a netip.AddrPort) error {
		seen = append(seen, a)
		if a == targets[0] {
			return boom
		}
		return nil
	})
	if err != nil || !slices.Equal(seen, targets) {
		t.Fatalf("one failed: %v, sent to %v", err, seen)
	}

	// The last succeeds after earlier failures.
	err = fanOut(targets, func(a netip.AddrPort) error {
		if a == targets[2] {
			return nil
		}
		return boom
	})
	if err != nil {
		t.Fatalf("last ok: %v", err)
	}

	// All fail: the first error comes back.
	n := 0
	err = fanOut(targets, func(netip.AddrPort) error {
		n++
		return errors.New("e" + string(rune('0'+n)))
	})
	if err == nil || err.Error() != "e1" || n != 3 {
		t.Fatalf("all failed: %v after %d sends", err, n)
	}
}

func TestIsWireGuardType(t *testing.T) {
	for b := 0; b < 256; b++ {
		if got, want := IsWireGuardType(byte(b)), b >= 1 && b <= 4; got != want {
			t.Errorf("IsWireGuardType(%d) = %v", b, got)
		}
	}
}

func TestFilterBatch(t *testing.T) {
	mk := func(first int) []byte {
		b := make([]byte, 16)
		b[0] = byte(first)
		return b
	}
	packets := [][]byte{mk(0), mk(1), mk(5), mk(2), mk(255), mk(4), mk(3)}
	sizes := []int{16, 16, 16, 16, 16, 16, 0}
	eps := []int{10, 11, 12, 13, 14, 15, 16}
	// n is 6: the seventh slot is beyond the batch and must stay untouched.
	kept, dropped := filterBatch(packets, sizes, eps, 6)
	if kept != 3 || dropped != 3 {
		t.Fatalf("kept %d dropped %d", kept, dropped)
	}
	for i, want := range []int{11, 13, 15} {
		if eps[i] != want || int(packets[i][0]) != []int{1, 2, 4}[i] {
			t.Errorf("slot %d: ep %d first byte %d", i, eps[i], packets[i][0])
		}
	}
	// Every buffer is still present exactly once.
	seen := map[*byte]bool{}
	for _, p := range packets {
		seen[&p[0]] = true
	}
	if len(seen) != len(packets) {
		t.Fatalf("buffers lost or duplicated: %d distinct", len(seen))
	}
	if eps[6] != 16 {
		t.Fatal("slot beyond the batch moved")
	}

	// A zero-length packet is dropped, and nothing indexes into it.
	kept, dropped = filterBatch([][]byte{{}}, []int{0}, []int{0}, 1)
	if kept != 0 || dropped != 1 {
		t.Fatalf("empty packet: kept %d dropped %d", kept, dropped)
	}
}

// TestSetsConcurrentSwap checks, under -race, that a reader sees one list or
// the other whole, never a mix, while writers swap and switch lists.
func TestSetsConcurrentSwap(t *testing.T) {
	s := NewSets()
	a := aps("192.0.2.1:1", "192.0.2.2:1", "192.0.2.3:1")
	b := aps("198.51.100.1:2", "198.51.100.2:2", "198.51.100.3:2")
	s.Set("aa", a, a[:1])
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				got := s.Targets("aa")
				ok := slices.Equal(got, a) || slices.Equal(got, b) || slices.Equal(got, a[:1]) || slices.Equal(got, b[:1])
				if !ok {
					t.Errorf("mixed list %v", got)
					return
				}
			}
		}()
	}
	for i := 0; i < 2000; i++ {
		if i%2 == 0 {
			s.Set("aa", b, b[:1])
		} else {
			s.Set("aa", a, a[:1])
		}
		s.UseQuiet("aa", i%3 == 0)
	}
	close(stop)
	wg.Wait()
}
