// Package version is the release of everything in this repository that
// ships together: warren, its first-party plugins and this SDK. A plugin
// built from this repository reports it in its handshakes.
package version

// Version is the software version (semver). The peer protocols and plugin
// contracts have their own versions, which change much less often.
const Version = "0.1.0"
