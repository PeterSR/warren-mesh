module github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack

go 1.26.3

require (
	github.com/warren-mesh/warren-mesh/sdk/go v0.0.0-00010101000000-000000000000
	golang.org/x/crypto v0.59.0
	golang.zx2c4.com/wireguard v0.0.0-20261024220952-b3bc704ef0ee
)

require (
	github.com/google/btree v1.1.2 // indirect
	golang.org/x/exp v0.0.0-20250711185948-6ae5c78190dc // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/time v0.15.0 // indirect
	golang.zx2c4.com/wintun v0.0.0-20230126152724-0fa3db229ce2 // indirect
	gvisor.dev/gvisor v0.0.0-20261008000517-3b87f090dbda // indirect
)

replace github.com/warren-mesh/warren-mesh/sdk/go => ../../sdk/go
