module github.com/warren-mesh/warren-mesh/plugins/warren-tailscale

go 1.26.3

require (
	github.com/warren-mesh/warren-mesh/sdk/go v0.0.0-00010101000000-000000000000
	go.yaml.in/yaml/v3 v3.0.6
)

require golang.org/x/sys v0.50.0 // indirect

replace github.com/warren-mesh/warren-mesh/sdk/go => ../../sdk/go
