// Package wireguard holds the end-to-end test of the WireGuard link
// (warren-link-wireguard-netstack): three real Warren nodes on one host, each
// with its own supervisor, joined over tcp and then moved onto the WireGuard
// link. See docs of the design, section 10.3. The test is Linux only and runs
// on the release Go only.
package wireguard
