// Package platform holds the few operating system calls Warren makes that
// differ between systems, behind small functions: peer credentials of a unix
// socket connection, hardening the process against same-user inspection,
// becoming a subreaper, and how long a unix socket path may be. The Linux
// versions are complete; the others say what protection they lose.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package platform
