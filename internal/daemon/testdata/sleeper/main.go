// Command sleeper is a test program that runs until it is stopped.
package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
)

func main() {
	if len(os.Args) != 3 || os.Args[1] != "--serve" {
		time.Sleep(time.Hour)
		return
	}
	ctx := context.Background()
	service, err := client.New("")
	if err != nil {
		panic(err)
	}
	label := os.Args[2]
	go func() {
		if label == "candidate" {
			gate := filepath.Join(os.Getenv("WARREN_PROGRAM_DIR"), "enable-candidate")
			for {
				if _, err := os.Stat(gate); err == nil {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
		}
		if err := service.Present(ctx, nil); err != nil {
			panic(err)
		}
	}()
	err = service.Listen(ctx, func(stream *client.Stream) {
		defer stream.Close()
		reader := bufio.NewReader(stream)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			if _, err := fmt.Fprintf(stream, "%s:%s\n", label, strings.TrimSpace(line)); err != nil {
				return
			}
		}
	})
	if err != nil {
		panic(err)
	}
}
