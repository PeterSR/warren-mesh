// Command napper is a test program that sleeps until it is stopped. It is
// the program inside test bundles: it imports next to nothing and is built
// stripped, so a bundle stays small enough to build, hash and unpack
// quickly under the race detector.
package main

import "time"

func main() { time.Sleep(time.Hour) }
