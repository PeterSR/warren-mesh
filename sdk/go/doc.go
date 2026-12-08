// Package sdk is the Go SDK for programs and plugins that run under Warren.
// Its packages are the stable surface of Warren's contracts:
//
//   - sdk/go/client: the service API (service.sock): presence, finding
//     services, streams, secrets.
//   - sdk/go/store: the store API (store.sock) of a StoreAccess role.
//   - sdk/go/link: the link contract (link.sock and dial.sock), with
//     sdk/go/link/bootstrap, the optional bootstrap protocol, and
//     sdk/go/link/tcplink, a plain TCP link.
//   - sdk/go/admission: the admission contract (admission.sock).
//   - sdk/go/supervisor: the supervisor contract, version 2, with
//     sdk/go/supervisor/process, a backend that runs launches as plain
//     processes.
//   - sdk/go/selector: the selector syntax objects carry.
//   - sdk/go/fetch: the URL fetch policy for artifacts.
//   - sdk/go/version: the release version.
//
// Warren's first-party plugins (cmd/warren-*) import these packages, never
// the core's internal packages, and the SDK itself uses only internal lib
// and framework packages, apart from a short frozen list (both are checked
// by go run ./scripts/layerlint). No exported identifier
// of an SDK package exposes anything from internal/
// (TestSDKExportsNoInternalTypes).
package sdk
