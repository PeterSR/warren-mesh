package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/termsafe"
)

// stdinIsTerminal reports whether standard input is a terminal. A variable
// so a test can stand in one.
var stdinIsTerminal = func() bool {
	fi, err := os.Stdin.Stat() // termsafe:ok only the file's mode
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// editor is the command to open a file with: $WARREN_EDITOR, $VISUAL,
// $EDITOR, else vi (notepad on Windows).
func editor() string {
	for _, v := range []string{"WARREN_EDITOR", "VISUAL", "EDITOR"} {
		if e := strings.TrimSpace(os.Getenv(v)); e != "" {
			return e
		}
	}
	if runtime.GOOS == "windows" {
		return "notepad"
	}
	return "vi"
}

// refusal is a change the node or the object's rules turned down: the
// editor opens again with the reason. Anything else (no node to talk to)
// ends the edit.
type refusal struct{ error }

// runEdit is `warren edit <kind> <name>`: the object as `get -o manifest`
// shows it opens in an editor, and what is saved is applied. An unchanged
// file is no change. A refusal opens the editor again on the same text with
// the reason as a comment at the top.
//
// The file is private (0600 in a directory of its own) and removed on every
// way out, except that text the user changed is never thrown away: when the
// edit ends without applying it (a failure, a changed object, a signal) the
// file is kept and its path is told. SIGTERM and SIGHUP end the editor and
// the edit; SIGINT is for the editor while it runs.
//
// Before the editor opens, the text must parse back to exactly the stored
// manifest: a rendering that loses a character or a number would otherwise
// be signed as the user's own.
//
// The control API takes no precondition on a version for a change to this
// node (warren/base is made by the daemon when it commits), so the check is
// the client's: the object's digest is read again just before the apply and
// must be what was opened. A change that lands between that read and the
// daemon's commit is overwritten with no trace: the window is one control
// round trip and the apply's own work. A change to another node (--node) is
// made as a signed request with a base, and the node answers stale-base.
func runEdit(c *client, w io.Writer, word, name, node string) (err error) {
	r, err := resourceFor(word, verbEdit)
	if err != nil {
		return err
	}
	kind := r.Name
	if !stdinIsTerminal() || !stdoutIsTerminal() {
		return errors.New("edit needs a terminal: use get -o manifest, change the file and apply -f")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	res, err := fetchObjects(ctx, c, kind, name, node)
	if err != nil {
		return err
	}
	if len(res.Objects) == 0 {
		return fmt.Errorf("no %s named %q", kind, name)
	}
	if len(res.Objects) > 1 {
		return fmt.Errorf("%s/%s is held for several signers: pass --node <name>", kind, name)
	}
	first := res.Objects[0]
	text, err := objectYAML(first.Object, true)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "warren-edit-")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, strings.ToLower(kind)+"-"+name+".yaml")
	defer func() {
		if err != nil {
			if b, rerr := os.ReadFile(path); rerr == nil {
				if t := stripComments(b); len(bytes.TrimSpace(t)) > 0 && !bytes.Equal(t, text) {
					fmt.Fprintf(termErr(), "your text is kept in %s\n", path)
					return
				}
			}
		}
		os.RemoveAll(dir)
	}()
	if err := os.WriteFile(path, text, 0o600); err != nil {
		return err
	}
	if err := roundTrips(path, first.Object); err != nil {
		return err
	}
	current, note := text, ""
	for {
		body := current
		if note != "" {
			body = append([]byte(note), body...)
		}
		if err := os.WriteFile(path, body, 0o600); err != nil {
			return err
		}
		if err := runEditor(ctx, path); err != nil {
			return err
		}
		saved, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		saved = stripComments(saved)
		if len(bytes.TrimSpace(saved)) == 0 {
			return errors.New("the file is empty: nothing applied")
		}
		if bytes.Equal(saved, current) {
			if note == "" {
				fmt.Fprintf(w, "%s/%s unchanged\n", kind, name)
				return nil
			}
			return errors.New("not changed since the refusal: nothing applied")
		}
		current = saved
		err = applyEdited(ctx, c, w, kind, name, node, first.Digest, path)
		var ref refusal
		if !errors.As(err, &ref) {
			return err
		}
		note = commentOf(ref.Error())
	}
}

// runEditor opens path in the editor and waits. A shell takes the command so
// that $EDITOR may carry arguments, as for git and kubectl. SIGINT is caught
// and dropped here, only while the editor runs: a caught signal is back to
// its default in the child, so the editor gets Ctrl-C as it would from a
// shell, and warren does not die with it.
func runEditor(ctx context.Context, path string) error {
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.CommandContext(ctx, "cmd", "/c", editor()+` "`+path+`"`)
	} else {
		cmd = exec.CommandContext(ctx, "sh", "-c", editor()+` "$@"`, "sh", path)
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr // termsafe:ok the editor owns the terminal
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	defer signal.Stop(sig)
	err := cmd.Run()
	if ctx.Err() != nil {
		return errors.New("interrupted: nothing applied")
	}
	if err != nil {
		return fmt.Errorf("the editor failed: %w (nothing applied)", err)
	}
	return nil
}

// stripComments drops the comment lines at the top of the file, which are
// the reason of an earlier refusal.
func stripComments(b []byte) []byte {
	for len(b) > 0 && b[0] == '#' {
		i := bytes.IndexByte(b, '\n')
		if i < 0 {
			return nil
		}
		b = b[i+1:]
	}
	return b
}

// commentOf makes a refusal into comment lines for the top of the file. The
// reason can come from another node: each line is cleaned.
func commentOf(reason string) string {
	var b strings.Builder
	b.WriteString("# The change was refused. Fix it below, or leave the text as it is to cancel.\n")
	for _, l := range strings.Split(strings.TrimSpace(reason), "\n") {
		b.WriteString("# " + termsafe.Line(l) + "\n")
	}
	return b.String()
}

// roundTrips checks that the file parses back, as apply reads it, to exactly
// the stored manifest.
func roundTrips(path string, stored json.RawMessage) error {
	m, err := manifestOf(stored)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	var want daemon.Manifest
	if err := json.Unmarshal(raw, &want); err != nil {
		return err
	}
	objs, err := readManifests(path, "")
	if err != nil || len(objs) != 1 || !sameManifest(want, objs[0]) {
		return errors.New("this object does not survive a YAML round trip, so it is not opened: use get -o json and apply -f")
	}
	return nil
}

// sameManifest compares what apply would send: kind, name, labels,
// annotations and spec (numbers kept exact).
func sameManifest(a, b daemon.Manifest) bool {
	return a.Kind == b.Kind && a.Metadata.Name == b.Metadata.Name &&
		sameStrings(a.Metadata.Labels, b.Metadata.Labels) && sameStrings(a.Metadata.Annotations, b.Metadata.Annotations) &&
		sameSpecJSON(a.Spec, b.Spec)
}

func sameStrings(a, b map[string]string) bool {
	return len(a) == len(b) && (len(a) == 0 || reflect.DeepEqual(a, b))
}

// sameSpecJSON compares two specs as decoded values, numbers as written
// (json.Number), an absent spec and an empty one the same.
func sameSpecJSON(a, b json.RawMessage) bool {
	norm := func(r json.RawMessage) (any, bool) {
		if len(bytes.TrimSpace(r)) == 0 {
			return map[string]any{}, true
		}
		v, err := decodeJSON(r)
		if err != nil {
			return nil, false
		}
		if v == nil {
			v = map[string]any{}
		}
		return v, true
	}
	x, ok1 := norm(a)
	y, ok2 := norm(b)
	return ok1 && ok2 && reflect.DeepEqual(x, y)
}

// applyEdited applies the saved file as apply -f does, to the object it was
// opened for, unless that object changed in the meantime.
func applyEdited(ctx context.Context, c *client, w io.Writer, kind, name, node, digest, path string) error {
	objs, err := readManifests(path, "")
	if err != nil {
		return refusal{err}
	}
	if len(objs) != 1 {
		return refusal{fmt.Errorf("the file holds %d objects: edit changes one", len(objs))}
	}
	if o := objs[0]; o.Kind != kind || o.Metadata.Name != name {
		return refusal{fmt.Errorf("the file holds %s/%s, but %s/%s is being edited: a changed kind or name is a different object (use apply)", o.Kind, o.Metadata.Name, kind, name)}
	}
	now, err := fetchObjects(ctx, c, kind, name, node)
	if err != nil {
		return err
	}
	if len(now.Objects) != 1 || now.Objects[0].Digest != digest {
		return fmt.Errorf("%s/%s changed while it was open: nothing applied, edit it again", kind, name)
	}
	warnSelectors(objs)
	var res changesResponse
	cctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	if err := c.call(cctx, "POST", "/v1/control/apply", map[string]any{"node": node, "objects": objs}, &res); err != nil { // output:ok the change is shown by the edit as apply shows it
		var dial *net.OpError
		if ctx.Err() != nil {
			return errors.New("interrupted")
		}
		if errors.As(err, &dial) {
			return explain(err)
		}
		return refusal{explain(err)}
	}
	for _, ch := range res.Changes {
		fmt.Fprintln(w, changeLine(ch.Kind, ch.Name, ch.Outcome, ch.Reason, ch.Generation))
		if !ch.failed() {
			continue
		}
		line := changeLine(ch.Kind, ch.Name, ch.Outcome, ch.Reason, ch.Generation)
		if ch.Guard != "" {
			line += " guard " + ch.Guard
		}
		switch ch.Outcome {
		case "not-accepted", "unknown-field", "uid-mismatch", "expired", "guard-unavailable":
			return refusal{errors.New(line)}
		case "stale-base":
			// The node's copy is newer than the one opened: another edit of
			// the same base would come back the same, so the edit ends and
			// the text is kept.
			return fmt.Errorf("%s changed while it was open (%s): nothing applied, edit it again", kind+"/"+name, line)
		}
		return fmt.Errorf("not made: %s", line)
	}
	if res.Stopped != "" {
		return refusal{fmt.Errorf("stopped: %s", res.Stopped)}
	}
	return nil
}
