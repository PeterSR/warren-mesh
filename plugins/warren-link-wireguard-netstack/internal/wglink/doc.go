// Package wglink holds the WireGuard netstack link's logic. This part is the
// pure core: configuration, key and address derivation, the advert, the plan
// from adverts to peers, the DNS cache and interface selection. Nothing here
// opens a socket, reads the clock or sleeps; time and lookups are passed in.
package wglink

// Program is the Program, Link and StoreAccess name this plugin runs as, and
// the owner of its Status name.
const Program = "wireguard-netstack"

// ExitConfig is the exit code for a configuration the plugin refuses.
const ExitConfig = 2
