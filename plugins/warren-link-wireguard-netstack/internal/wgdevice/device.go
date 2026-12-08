package wgdevice

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
	"syscall"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgbind"
	"golang.zx2c4.com/wireguard/device"
	"golang.zx2c4.com/wireguard/tun/netstack"
)

// Device is one wireguard-go device over its own netstack and a candidate-set
// bind. Nothing here decides anything.
type Device struct {
	dev  *device.Device
	Bind *wgbind.Bind
	Net  *netstack.Net
	Addr netip.Addr // this node's tunnel address
	port int

	betweenSteps func() // a test hook: runs between the two steps of Up
}

// Open builds the netstack and the device with its private key. Up binds
// listenPort.
func Open(addr netip.Addr, mtu int, priv [32]byte, listenPort int, log *slog.Logger) (*Device, error) {
	tun, tnet, err := netstack.CreateNetTUN([]netip.Addr{addr}, nil, mtu)
	if err != nil {
		return nil, err
	}
	bind := wgbind.New()
	logger := &device.Logger{
		Verbosef: func(string, ...any) {},
		Errorf:   func(f string, a ...any) { log.Warn("wireguard-go: " + strings.TrimSpace(fmt.Sprintf(f, a...))) },
	}
	dev := device.NewDevice(tun, bind, logger)
	if err := dev.IpcSet("private_key=" + hex.EncodeToString(priv[:]) + "\n"); err != nil {
		dev.Close()
		return nil, err
	}
	return &Device{dev: dev, Bind: bind, Net: tnet, Addr: addr, port: listenPort}, nil
}

// Up makes one attempt to bind the UDP port and bring the device up.
//
// The netstack asks the device to come up by itself when it is created, on
// wireguard-go's own goroutine and at a time nobody controls. A bind that
// fails resets the device's port to 0 and takes the device down, so a port
// written before that attempt is lost and a later Up binds a random port. The
// order here leaves no such window: bring the device up first (it binds some
// port, or is up already), then write the port, which rebinds it and fails
// while the port is busy, leaving the device up so the next attempt tries
// again. The port actually bound is read back and must be the one asked for.
func (d *Device) Up() error {
	if err := d.dev.Up(); err != nil {
		return err
	}
	if d.betweenSteps != nil {
		d.betweenSteps()
	}
	if err := d.dev.IpcSet(fmt.Sprintf("listen_port=%d\n", d.port)); err != nil {
		return err
	}
	st, err := d.State()
	if err != nil {
		return err
	}
	if d.port != 0 && int(st.ListenPort) != d.port {
		return fmt.Errorf("the device bound UDP port %d, not the configured %d: %w", st.ListenPort, d.port, syscall.EADDRINUSE)
	}
	return nil
}

// IsAddrInUse reports whether err is a refusal to bind a port that is taken.
func IsAddrInUse(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.EADDRINUSE) {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "address already in use") || strings.Contains(s, "Only one usage of each socket address")
}

// IpcSet applies device text; for tests and for Apply.
func (d *Device) IpcSet(s string) error { return d.dev.IpcSet(s) }

// IpcGet reads the device text.
func (d *Device) IpcGet() (string, error) { return d.dev.IpcGet() }

// State reads the device's state.
func (d *Device) State() (State, error) {
	s, err := d.dev.IpcGet()
	if err != nil {
		return State{}, err
	}
	return ParseState(s)
}

// Apply writes the actions into the bind and the device. It carries on past an
// error and returns them joined.
func (d *Device) Apply(a Actions, keepalive int) error {
	var errs []error
	for _, p := range a.Candidates {
		d.Bind.SetCandidates(p.Key, p.Candidates, p.Quiet)
	}
	for k, q := range a.Quiet {
		d.Bind.UseQuiet(k, q)
	}
	set := func(text string, err error) {
		if err == nil {
			err = d.dev.IpcSet(text)
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	for _, k := range a.Reset {
		set(ResetText(k))
	}
	for _, p := range a.Add {
		set(AddPeerText(p, keepalive))
	}
	for _, k := range a.Remove {
		set(RemoveText(k))
		d.Bind.Sets().Delete(k)
	}
	return errors.Join(errs...)
}

// Close stops the device.
func (d *Device) Close() { d.dev.Close() }
