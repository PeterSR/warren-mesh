// Command stub stands in for a registered binary that root tests must not
// compile (a RootTestStub binary, such as the WireGuard link with its
// userspace network stack). testbin.Build builds it under the binary's name.
// It ignores its arguments and environment, serves nothing and waits for an
// interrupt or termination signal, then exits 0. A Program that runs it stays
// up, holds no routes and answers nothing. Once it is ready to take the
// signal it writes one line, "ready", to standard output, so a test needs no
// sleep.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	fmt.Println("ready")
	<-c
}
