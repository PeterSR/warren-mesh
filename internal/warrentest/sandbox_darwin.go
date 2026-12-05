//go:build darwin

package warrentest

// rlimitNproc is RLIMIT_NPROC, which the syscall package lacks on macOS.
const rlimitNproc = 7
