package tailscale

import "context"

// Device is a device on the tailnet: its tailnet IPv4 address and machine name.
type Device = device

// LocalAPI is a client for tailscaled's local API.
type LocalAPI = localAPI

// NewLocalAPI makes a client for the tailscaled socket (DefaultSocket if empty).
func NewLocalAPI(socket string) *LocalAPI { return newLocalAPI(socket) }

// NormaliseTag gives the tag as tailscaled reports it: "tag:name".
func NormaliseTag(tag string) string { return normaliseTag(tag) }

// Snapshot is this device and the online devices that carry tag.
func (l *localAPI) Snapshot(ctx context.Context, tag string) (self Device, peers []Device, err error) {
	return l.snapshot(ctx, tag)
}

// Whois is the device at ip: its machine name, and whether it carries tag.
func (l *localAPI) Whois(ctx context.Context, ip, tag string) (name string, tagged bool, err error) {
	l.mu.Lock()
	known := l.suffix != ""
	l.mu.Unlock()
	if !known {
		if _, err := l.status(ctx); err != nil {
			return "", false, err
		}
	}
	return l.whois(ctx, ip, tag)
}
