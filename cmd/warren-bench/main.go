// Command warren-bench measures Warren streams. As a Program with a Service
// (`serve`) it is service "bench": it reads each stream to its end, discarding the bytes,
// and answers with one line: the byte count and the seconds it took. As a
// client (`send`) it streams a file into a socket (an admin/to/ socket, or
// any unix or TCP address for comparison) and prints the result.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: warren-bench serve | send --to <unix path or host:port> --file <path> | sink --listen host:port")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		serve()
	case "send":
		send(os.Args[2:])
	case "sink":
		sink(os.Args[2:])
	default:
		os.Exit(2)
	}
}

// count reads r to its end and writes the result line to w.
func count(r io.Reader, w io.Writer) {
	start := time.Now()
	n, _ := io.Copy(io.Discard, r)
	fmt.Fprintf(w, "%d %.6f\n", n, time.Since(start).Seconds())
}

func serve() {
	c, err := client.New("")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Stay present while running.
	go func() { _ = c.Present(ctx, nil) }()
	err = c.Listen(ctx, func(s *client.Stream) {
		defer s.Close()
		count(s, s)
		_ = client.CloseWrite(s)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func dial(to string) (net.Conn, error) {
	if strings.HasPrefix(to, "/") {
		return net.Dial("unix", to) // fsutil:ok a benchmark client of its own, reading only what Warren sends it
	}
	return net.Dial("tcp", to)
}

func send(args []string) {
	fs := flag.NewFlagSet("send", flag.ExitOnError)
	to := fs.String("to", "", "unix socket path or host:port")
	file := fs.String("file", "", "file to send")
	_ = fs.Parse(args)
	f, err := os.Open(*file)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer f.Close()
	start := time.Now()
	c, err := dial(*to)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	connected := time.Since(start) // connecting only: the receiver answers after the end of the data, so no earlier reply exists to time
	n, err := io.Copy(c, f)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = client.CloseWrite(c)
	line, err := bufio.NewReader(c).ReadString('\n')
	total := time.Since(start)
	if err != nil {
		fmt.Fprintln(os.Stderr, "no answer:", err)
		os.Exit(1)
	}
	var got int64
	var secs float64
	_, _ = fmt.Sscanf(line, "%d %f", &got, &secs)
	if got != n {
		fmt.Fprintf(os.Stderr, "sent %d bytes, other end got %d\n", n, got)
		os.Exit(1)
	}
	fmt.Printf("bytes=%d connect_ms=%.1f total_s=%.3f mb_per_s=%.1f\n", n, float64(connected.Microseconds())/1000, total.Seconds(), float64(n)/total.Seconds()/1e6)
}

// sink is the same receiver on a plain TCP port, for a baseline without Warren.
func sink(args []string) {
	fs := flag.NewFlagSet("sink", flag.ExitOnError)
	listen := fs.String("listen", ":17999", "")
	_ = fs.Parse(args)
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			count(c, c)
		}()
	}
}
