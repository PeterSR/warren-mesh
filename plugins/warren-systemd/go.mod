module github.com/warren-mesh/warren-mesh/plugins/warren-systemd

go 1.26.0

require (
	github.com/warren-mesh/warren-mesh/sdk/go v0.0.0-00010101000000-000000000000
	golang.org/x/sys v0.50.0
)

require go.yaml.in/yaml/v3 v3.0.6 // indirect

replace github.com/warren-mesh/warren-mesh/sdk/go => ../../sdk/go
