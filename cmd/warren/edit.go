package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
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
// the reason as a comment at the top. The file is private, in a directory
// of its own, and removed on every way out; SIGTERM and SIGHUP end the
// editor and the edit.
func runEdit(c *client, w io.Writer, word, name, node string) error {
	if _, ok := pseudoKind(word); ok {
		return fmt.Errorf("%s is a read-only view: peers label changes a peer's labels", word)
	}
	kind, err := resolveWord(word)
	if err != nil {
		return err
	}
	if object.IsFact(kind) {
		return fmt.Errorf("%s is a fact its author wrote: it cannot be edited", kind)
	}
	if kind == object.KindSecret {
		return errors.New("a Secret's values are never shown or edited as a manifest: use secret create")
	}
	if !stdinIsTerminal() || !stdoutIsTerminal() {
		return errors.New("edit needs a terminal: use get -o manifest, change the file and apply -f")
	}
	res, err := fetchObjects(c, kind, name, node)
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
	text, err := manifestYAML(first.Object)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "warren-edit-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	// Ctrl-C belongs to the editor: it is the terminal's foreground
	// process, and many editors take it as a key.
	signal.Ignore(os.Interrupt)
	defer signal.Reset(os.Interrupt)
	path := filepath.Join(dir, strings.ToLower(kind)+"-"+name+".yaml")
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
		err = applyEdited(ctx, c, w, kind, name, node, first.Digest, saved)
		var ref refusal
		if !errors.As(err, &ref) {
			return err
		}
		note = commentOf(ref.Error())
	}
}

// runEditor opens path in the editor and waits. A shell takes the command so
// that $EDITOR may carry arguments, as for git and kubectl.
func runEditor(ctx context.Context, path string) error {
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.CommandContext(ctx, "cmd", "/c", editor()+` "`+path+`"`)
	} else {
		cmd = exec.CommandContext(ctx, "sh", "-c", editor()+` "$@"`, "sh", path)
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr // termsafe:ok the editor owns the terminal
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

// commentOf makes a refusal into comment lines for the top of the file.
func commentOf(reason string) string {
	var b strings.Builder
	b.WriteString("# The change was refused. Fix it below, or leave the text as it is to cancel.\n")
	for _, l := range strings.Split(strings.TrimSpace(reason), "\n") {
		b.WriteString("# " + l + "\n")
	}
	return b.String()
}

// applyEdited applies the saved text as apply -f does, to the object it was
// opened for, unless that object changed in the meantime.
func applyEdited(ctx context.Context, c *client, w io.Writer, kind, name, node, digest string, saved []byte) error {
	f, err := os.CreateTemp("", "warren-edit-*.yaml")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(saved); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	objs, err := readManifests(f.Name(), "")
	if err != nil {
		return refusal{err}
	}
	if len(objs) != 1 {
		return refusal{fmt.Errorf("the file holds %d objects: edit changes one", len(objs))}
	}
	if o := objs[0]; o.Kind != kind || o.Metadata.Name != name {
		return refusal{fmt.Errorf("the file holds %s/%s, but %s/%s is being edited: a changed kind or name is a different object (use apply)", o.Kind, o.Metadata.Name, kind, name)}
	}
	// The control API takes no precondition on a version, so the check is
	// the client's: the object must be what it was when it was read. The
	// window left is the time between this look and the change.
	now, err := fetchObjects(c, kind, name, node)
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
	if err := c.call(cctx, "POST", "/v1/control/apply", map[string]any{"node": node, "objects": objs}, &res); err != nil {
		var dial *net.OpError
		if errors.As(err, &dial) {
			return explain(err)
		}
		return refusal{explain(err)}
	}
	for _, ch := range res.Changes {
		fmt.Fprintln(w, changeLine(ch.Kind, ch.Name, ch.Outcome, ch.Reason, ch.Generation))
		switch ch.Outcome {
		case "stale-base", "not-accepted", "unknown-field", "uid-mismatch", "expired", "guard-unavailable":
			return refusal{errors.New(changeLine(ch.Kind, ch.Name, ch.Outcome, ch.Reason, ch.Generation))}
		}
	}
	if res.Stopped != "" {
		return refusal{fmt.Errorf("stopped: %s", res.Stopped)}
	}
	return nil
}
