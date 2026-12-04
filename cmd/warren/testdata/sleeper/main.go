// Command sleeper sleeps for the number of seconds in its first argument.
// The multi-mesh test runs copies of it as Programs: unlike a system sleep,
// it does not pick its behaviour from its own file name, so a copy under any
// name still sleeps.
package main

import (
	"os"
	"strconv"
	"time"
)

func main() {
	secs := 60
	if len(os.Args) > 1 {
		if n, err := strconv.Atoi(os.Args[1]); err == nil {
			secs = n
		}
	}
	time.Sleep(time.Duration(secs) * time.Second)
}
