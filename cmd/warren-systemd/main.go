// Command warren-systemd is the Warren supervisor for the user manager.
package main

import (
	"fmt"
	"os"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "warren-systemd:", err)
		os.Exit(1)
	}
}
