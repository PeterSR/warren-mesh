//go:build unix && !linux && !darwin

package own

// No immediate reset and no way to see the send queue: an abort of a socket
// goes by SO_LINGER 0 alone, and a socket that was half closed is shut down
// gracefully.
func resetNow(int) bool { return false }

func sendQueueEmpty(int) bool { return false }
