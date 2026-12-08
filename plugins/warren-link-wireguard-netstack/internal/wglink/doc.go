// Package wglink holds the WireGuard netstack link's logic. This part is the
// pure core: configuration, key and address derivation, the advert, the plan
// from adverts to peers, the DNS cache and interface selection. Nothing here
// opens a socket or sleeps, and the pure parts (everything but Resolver) read
// no clock: time is passed in. Resolver is the package's one shell: it starts
// goroutines, bounds each lookup with a context deadline, and calls the clock
// and the lookup it is given.
package wglink

// Program is the Program, Link and StoreAccess name this plugin runs as, and
// the owner of its Status name.
const Program = "wireguard-netstack"

// ExitConfig is the exit code for a configuration the plugin refuses.
const ExitConfig = 2
