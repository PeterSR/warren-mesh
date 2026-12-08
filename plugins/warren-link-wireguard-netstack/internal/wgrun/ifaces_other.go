//go:build !linux

package wgrun

func temporaryAddrs() map[tempKey]bool { return nil }
