//go:build darwin

package handover

// msgNoSignal is zero here: macOS has no such flag. Go's runtime already
// turns SIGPIPE into EPIPE for a write on any descriptor but 1 and 2.
const msgNoSignal = 0
