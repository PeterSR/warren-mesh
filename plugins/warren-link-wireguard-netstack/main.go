// Command warren-link-wireguard-netstack is the WireGuard link plugin. This
// is the WG-5 skeleton: it links the pinned wireguard-go and gVisor through the
// spike so the cross build and the gVisor gate see them, and does nothing
// else. WG-9 replaces it.
package main

import (
	"fmt"
	"net/netip"
	"os"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/spike"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-version" {
		fmt.Println(version.Version)
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "-spike" {
		n, err := spike.NewNode(netip.MustParseAddr("10.1.0.1"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		n.Close()
		return
	}
	fmt.Fprintln(os.Stderr, "warren-link-wireguard-netstack: not built yet")
	os.Exit(2)
}
