package wgdevice

import (
	"io"
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func testDevice(t *testing.T, port int) *Device {
	t.Helper()
	var priv [32]byte
	priv[0], priv[31] = 8, 64
	priv[5] = 7
	d, err := Open(netip.MustParseAddr("fd00::1"), 1420, priv, port, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	return d
}

func TestDeviceAppliesActionsAndReadsState(t *testing.T) {
	d := testDevice(t, 0)
	if err := d.Up(); err != nil {
		t.Fatal(err)
	}
	st, err := d.State()
	if err != nil || st.ListenPort == 0 || len(st.Peers) != 0 {
		t.Fatalf("%+v %v", st, err)
	}
	p := peer(1, "127.0.0.1:9", "127.0.0.1:10")
	if err := d.Apply(Actions{Candidates: []wglink.Peer{p}, Add: []wglink.Peer{p}}, 25); err != nil {
		t.Fatal(err)
	}
	if got := d.Bind.Candidates(p.Key); len(got) != 2 {
		t.Errorf("candidates %v", got)
	}
	st, _ = d.State()
	if info, ok := st.Peers[p.Key]; !ok || info.Endpoint != "set:"+p.Key || !info.Handshake.IsZero() {
		t.Fatalf("peer %+v", st.Peers)
	}
	if err := d.Apply(Actions{Quiet: map[string]bool{p.Key: true}}, 25); err != nil {
		t.Fatal(err)
	}
	if got := d.Bind.Candidates(p.Key); len(got) != 1 {
		t.Errorf("quiet candidates %v", got)
	}
	if err := d.Apply(Actions{Reset: []string{p.Key}, Remove: []string{p.Key}}, 25); err != nil {
		t.Fatal(err)
	}
	st, _ = d.State()
	if len(st.Peers) != 0 || len(d.Bind.Candidates(p.Key)) != 0 {
		t.Errorf("peer not removed: %+v", st.Peers)
	}
}

func TestBusyPortIsRecognised(t *testing.T) {
	held, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	port := held.LocalAddr().(*net.UDPAddr).Port
	d := testDevice(t, port)
	err = d.Up()
	if err == nil {
		t.Skip("the port could be shared on this system")
	}
	if !IsAddrInUse(err) {
		t.Errorf("not recognised as a busy port: %v", err)
	}
	held.Close()
	if err := d.Up(); err != nil {
		t.Errorf("up after the port was freed: %v", err)
	}
	if IsAddrInUse(nil) || IsAddrInUse(io.EOF) {
		t.Error("recognised something else")
	}
}

// A port that is busy when the device is told to bind it must never end as a
// success on another port. The netstack's own "up" request reaches the device
// on its own goroutine at any time. The test starts with the device down (that
// request has been served and the device taken down again) and plays the
// request's worst moment for the old order (the port written, then Up):
// between the two steps it tries to bring the device up and fails on the busy
// port, which resets the device's port to 0. With the current order (Up, then
// the port, then a read back) the hook's Up is a no-op, so the test is a
// guard on the result: Up never reports success on a port that is not the
// asked one, whichever of the two guards would have caught it.
func TestUpNeverSucceedsOnAnotherPort(t *testing.T) {
	held, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	port := held.LocalAddr().(*net.UDPAddr).Port
	d := testDevice(t, port)
	testwait.For(t, "the netstack's own up request", func() bool {
		st, err := d.State()
		return err == nil && st.ListenPort != 0
	})
	if err := d.dev.Down(); err != nil {
		t.Fatal(err)
	}
	d.betweenSteps = func() { _ = d.dev.Up() }
	err = d.Up()
	if err == nil {
		st, _ := d.State()
		t.Fatalf("Up reported success on port %d, not the busy %d", st.ListenPort, port)
	}
	if !IsAddrInUse(err) {
		t.Errorf("not a busy port error: %v", err)
	}
	held.Close()
	d.betweenSteps = nil
	if err := d.Up(); err != nil {
		t.Fatal(err)
	}
	if st, _ := d.State(); int(st.ListenPort) != port {
		t.Errorf("bound %d, want %d", st.ListenPort, port)
	}
}

// The reset puts a peer that has a concrete endpoint back on its candidate set,
// so the next initiation fans out again.
func TestApplyResetWritesTheSetEndpoint(t *testing.T) {
	d := testDevice(t, 0)
	if err := d.Up(); err != nil {
		t.Fatal(err)
	}
	p := peer(1, "127.0.0.1:9")
	if err := d.Apply(Actions{Candidates: []wglink.Peer{p}, Add: []wglink.Peer{p}}, 25); err != nil {
		t.Fatal(err)
	}
	if err := d.IpcSet("public_key=" + p.Key + "\nendpoint=127.0.0.1:9\n"); err != nil {
		t.Fatal(err)
	}
	if got, _ := d.IpcGet(); !strings.Contains(got, "endpoint=127.0.0.1:9\n") {
		t.Fatalf("no concrete endpoint to reset:\n%s", got)
	}
	if err := d.Apply(Actions{Reset: []string{p.Key}}, 25); err != nil {
		t.Fatal(err)
	}
	got, _ := d.IpcGet()
	if !strings.Contains(got, "endpoint=set:"+p.Key+"\n") {
		t.Errorf("after the reset:\n%s", got)
	}
}
