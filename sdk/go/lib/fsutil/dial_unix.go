package fsutil

import (
	"context"
	"net"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
)

// DialUnix connects to the unix socket at path with d (nil is a zero
// Dialer) and returns the connection read through handover.Guard. Every
// unix connection Warren makes comes from here or from ListenUnix's
// listener, so that every plain read on one closes a descriptor the peer
// attached to it, which macOS would otherwise install in Warren's table (see
// handover.Guard). A testlint rule keeps raw unix dials out of the rest of
// the repository.
func DialUnix(ctx context.Context, d *net.Dialer, path string) (net.Conn, error) {
	if d == nil {
		d = &net.Dialer{}
	}
	c, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	return handover.Guard(c), nil
}
