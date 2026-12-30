package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	sdkclient "github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

// errNoAnswer is a stream that ended before anything came back and before all
// input was sent. The operator's sockets give no reason for a refusal.
var errNoAnswer = errors.New("the stream ended before it answered: the service may have refused it (its allow, or the node's inbound), or nothing is ready to serve it")

// parseDialAddress takes "service@node" and its URL form, both by the rules
// of the URL form.
func parseDialAddress(arg string) (service, node string, err error) {
	if len(arg) >= len("warren:") && strings.EqualFold(arg[:len("warren:")], "warren:") {
		return grammar.ParseServiceURL(arg)
	}
	service, node, err = grammar.ParseServiceURL("warren:" + arg)
	if err != nil {
		// Without the URL the user did not write.
		return "", "", fmt.Errorf("address %q: %w", arg, errors.Unwrap(err))
	}
	if service+"@"+node != arg {
		return "", "", fmt.Errorf(`address %q: "//" is only for warren://`, arg)
	}
	return service, node, nil
}

// dialService opens a stream to a service as this node's operator, through
// the socket Warren keeps for it in admin/to/.
func dialService(ctx context.Context, ctl *client, address string) (net.Conn, error) {
	service, node, err := parseDialAddress(address)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(node, "ed25519:") {
		// The sockets are named by node name.
		if node, err = nameOfKey(ctx, ctl, node); err != nil {
			return nil, err
		}
	}
	if err := checkControlDir(ctl.sock); err != nil {
		return nil, err
	}
	target := service + "@" + node
	runtimeDir := filepath.Dir(ctl.sock)
	conn, err := fsutil.DialUnix(ctx, nil, filepath.Join(runtimeDir, "admin", "to", target+".sock"))
	if err == nil {
		return conn, nil
	}
	// Warren not running and a service it does not know look the same here.
	probe, probeErr := fsutil.DialUnix(ctx, nil, ctl.sock)
	if probeErr != nil {
		return nil, explain(probeErr)
	}
	_ = probe.Close()
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("this node does not see a service %s", target)
	}
	return nil, err
}

// nameOfKey is the name of the active member with this key.
func nameOfKey(ctx context.Context, ctl *client, key string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var res membersResponse
	if err := ctl.call(ctx, "GET", "/v1/control/members", nil, &res); err != nil { // output:ok read to find a name, not shown
		return "", explain(err)
	}
	for _, m := range res.Members {
		if m.Key == key && m.Active && m.Name != "" {
			return m.Name, nil
		}
	}
	return "", fmt.Errorf("no active member has the key %s", key)
}

// pipeStream copies in to the stream and the stream to out, until the service
// ends its side. The end of in is passed on as a half close, so a service that
// reads to the end can still answer.
func pipeStream(conn net.Conn, in io.Reader, out io.Writer) error {
	defer conn.Close()
	sent := make(chan error, 1)
	go func() {
		_, err := io.Copy(conn, in)
		// Told before the half close: the service may end the stream on it.
		sent <- err
		if err != nil {
			if !hungUp(err) {
				_ = conn.Close() // in failed: do not wait for an answer to half a request
			}
			return
		}
		_ = sdkclient.CloseWrite(conn)
	}()
	n, err := io.Copy(out, conn)
	var sendErr error
	allSent := false
	select {
	case sendErr = <-sent:
		allSent = sendErr == nil
	default:
	}
	switch {
	case sendErr != nil && !hungUp(sendErr):
		return sendErr
	case err != nil && (n > 0 || !hungUp(err)):
		return err
	case n == 0 && (err != nil || !allSent):
		return errNoAnswer
	}
	return nil
}

// hungUp reports whether err is the other side closing the connection.
func hungUp(err error) bool {
	return errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)
}

// dialOut is where the bytes of a stream go: as they are to a pipe or a file,
// cleaned to a terminal, since they come from another host.
func dialOut() io.Writer {
	if stdoutIsTerminal() {
		return newSanitizedWriter(termOut())
	}
	return rawOut()
}
