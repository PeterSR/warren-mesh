// Package sdkcore holds the tests that run the SDK against the real core: a
// plugin built on the SDK against Warren's admission hub, and two services
// talking across two core nodes through the TCP link. They live here, in the
// root module, because the SDK module cannot import the core.
package sdkcore
