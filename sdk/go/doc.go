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
//   - sdk/go/selector: the selector syntax objects carry, and the "warren:"
//     URL of one service address.
//   - sdk/go/fetch: the URL fetch policy for artifacts.
//   - sdk/go/version: the release version.
//
// The SDK is a Go module of its own and imports nothing else of this
// repository. Warren's first-party plugins (plugins/...), each a module of
// its own, import these packages, never the core's internal packages (both
// are checked by go run ./scripts/layerlint and, with the workspace off, by
// the compiler). The packages under sdk/go/lib and sdk/go/testkit are shared
// by Warren and the SDK and are outside the compatibility promise. No exported
// identifier of an SDK package exposes anything from them or from
// sdk/go/internal (TestSDKExportsNoInternalTypes).
package sdk
