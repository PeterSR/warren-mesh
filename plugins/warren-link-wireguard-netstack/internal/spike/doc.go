// Package spike is the WG-5 risk spike: two wireguard-go devices over the
// gVisor netstack and the candidate-set bind of package wgbind. It exists so
// the gVisor gate has a program that links and runs the pinned versions, and
// its tests assert WireGuard's roaming through a candidate-set endpoint.
package spike
