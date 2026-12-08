package svc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

type ChildSpec struct {
	Name, UID, Revision string
	Services            []Spec
	Reach               selector.PeerRules
}

// Runtime state for a single Child uid. The directory handles, outbound
// listeners and stream connections are never transferred to another uid.
type child struct {
	name, uid, path string
	root, to, serve *fsutil.ChildDir
	current         func(name, uid, spec string) bool
	reach           selector.PeerRules // Registry.mu
	out             *slots

	mu       sync.Mutex
	closed   bool
	revision string
	watches  []*os.File
	streams  map[*own.Conn]struct{}
}

// retiredPrefix names the directories under children/ that hold what a
// removed Child or a replaced to/ left behind.
const retiredPrefix = ".retired-"

type childBinding struct {
	UID, Root, To, Serve string
}

func validChild(name string) bool {
	return len(name) <= selector.MaxChildName && grammar.DNSLabel(name)
}

func (l *local) childName() string {
	if l.child == nil {
		return ""
	}
	return l.child.name
}

func (r *Registry) childRoot() string { return filepath.Join(r.cfg.RuntimeDir, "children") }

func (r *Registry) AddChild(s ChildSpec) error {
	if !validChild(s.Name) || !selector.ValidUID(s.UID) {
		return errors.New("invalid Child identity")
	}
	r.childMu.Lock()
	defer r.childMu.Unlock()
	r.mu.Lock()
	c := r.children[s.Name]
	r.mu.Unlock()
	if c != nil && c.uid != s.UID {
		if err := r.removeChild(s.Name); err != nil {
			return err
		}
		c = nil
	}
	var err error
	fresh := c == nil
	if fresh {
		c, err = r.bindChild(s.Name, s.UID)
		if err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		if fresh {
			c.close()
		}
		return errors.New("registry closed")
	}
	c.mu.Lock()
	c.revision = s.Revision
	c.mu.Unlock()
	c.reach = s.Reach
	r.children[c.name] = c
	for id, l := range r.locals {
		if l.child == c {
			delete(r.locals, id)
		}
	}
	for _, spec := range s.Services {
		id := targetID(spec.ID, c.name)
		r.locals[id] = &local{id: id, spec: spec, child: c, childSpec: s.Revision, in: newSlots(MaxStreamsPerLocal)}
	}
	r.nextProbe = time.Time{}
	if fresh {
		c.watch(func() { r.probeChild(c); r.syncTo() })
	}
	r.bump(true)
	return nil
}

func (r *Registry) bindChild(name, uid string) (*child, error) {
	root := r.childRoot()
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	if err := fsutil.CheckPrivateDir(root); err != nil {
		return nil, err
	}
	path, marker := filepath.Join(root, name), filepath.Join(root, "."+name+".json")
	b, _ := os.ReadFile(marker)
	var old childBinding
	_ = json.Unmarshal(b, &old)
	_, statErr := os.Lstat(path)
	switch {
	case statErr == nil && old.UID == uid:
		// Reopen only the directories originally bound to this uid.
	case os.IsNotExist(statErr) && old.UID == uid:
		return nil, errors.New("child directory was removed")
	default:
		if err := r.detachChild(name); err != nil {
			return nil, err
		}
		if err := os.Mkdir(path, 0o700); err != nil {
			return nil, err
		}
		for _, sub := range []string{"to", "serve"} {
			if err := os.Mkdir(filepath.Join(path, sub), 0o700); err != nil {
				return nil, err
			}
		}
	}
	c := &child{name: name, uid: uid, path: path, current: r.cfg.ChildCurrent,
		out: newSlots(MaxStreamsPerLocal), streams: map[*own.Conn]struct{}{}}
	for _, dir := range []struct {
		path string
		out  **fsutil.ChildDir
	}{{path, &c.root}, {filepath.Join(path, "serve"), &c.serve}} {
		var err error
		*dir.out, err = fsutil.OpenChildDir(dir.path)
		if err != nil {
			c.close()
			return nil, err
		}
	}
	// to/ is Warren's own output: a replaced one is recreated, not an error.
	c.to, _ = fsutil.OpenChildDir(filepath.Join(path, "to"))
	if c.to != nil && old.UID == uid && c.to.Identity() != old.To {
		_ = c.to.Close()
		c.to = nil
	}
	if c.to == nil {
		if _, err := c.repairTo(r.retirePath); err != nil {
			c.close()
			return nil, err
		}
	}
	binding := childBinding{uid, c.root.Identity(), c.to.Identity(), c.serve.Identity()}
	if old.UID == uid && (old.Root != binding.Root || old.Serve != binding.Serve) {
		c.close()
		return nil, errors.New("child directory was replaced")
	}
	if old != binding {
		data, _ := json.Marshal(binding)
		if err := fsutil.WriteAtomic(marker, data, 0o600); err != nil {
			c.close()
			return nil, err
		}
	}
	return c, nil
}

// RemoveChild closes both directions, then renames the old directories into
// a retired directory. A background remover deletes that later, without
// following symlinks or crossing mounts.
func (r *Registry) RemoveChild(name string) error {
	r.childMu.Lock()
	defer r.childMu.Unlock()
	return r.removeChild(name)
}

func (r *Registry) removeChild(name string) error {
	r.mu.Lock()
	c := r.children[name]
	delete(r.children, name)
	if c != nil {
		for id, l := range r.locals {
			if l.child == c {
				delete(r.locals, id)
			}
		}
		r.bump(true)
	}
	r.mu.Unlock()
	if c != nil {
		r.syncTo()
		c.close()
	}
	return r.detachChild(name)
}

func (r *Registry) detachChild(name string) error {
	root := r.childRoot()
	if err := fsutil.CheckPrivateDir(root); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	path := filepath.Join(root, name)
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	dst, err := os.MkdirTemp(root, retiredPrefix)
	if err != nil {
		return err
	}
	if err := os.Rename(path, filepath.Join(dst, name)); err != nil {
		_ = os.Remove(dst)
		return err
	}
	_ = os.Remove(filepath.Join(root, "."+name+".json"))
	r.removeRetired(dst)
	return nil
}

// retirePath moves path into a fresh retired directory under the child root.
func (r *Registry) retirePath(path string) {
	dst, err := os.MkdirTemp(r.childRoot(), retiredPrefix)
	if err != nil {
		return
	}
	if err := os.Rename(path, filepath.Join(dst, filepath.Base(path))); err != nil {
		_ = os.Remove(dst)
		return
	}
	r.removeRetired(dst)
}

// Retired directories are deleted a little at a time. Each gets one bounded
// pass per turn; a tree that is not finished goes to the back of the queue
// and waits longer each time, so a sandbox that keeps a retired tree growing
// cannot hold up the others or burn the CPU.
const (
	retireQueueMax    = 1024
	retireTurnEntries = 20000
	retireTurnTime    = 25 * time.Millisecond
	retireMaxBackoff  = 10 * time.Minute
)

// retireBackoff is the wait after the first unfinished pass; it doubles.
var retireBackoff = time.Second

type retireItem struct {
	path     string
	attempts int
	due      time.Time
}

// removeRetired queues a retired directory. The callers hold Registry and
// child locks, so nothing is deleted here: the directory was already renamed
// out of the way. A queue that is full leaves the directory on disk for the
// next start to pick up.
func (r *Registry) removeRetired(dst string) {
	r.retireMu.Lock()
	if r.retireBusy == dst {
		r.retireMu.Unlock()
		return
	}
	for _, it := range r.retireQ {
		if it.path == dst {
			r.retireMu.Unlock()
			return
		}
	}
	if n := len(r.retireQ); n+btoi(r.retireBusy != "") >= retireQueueMax {
		warn := !r.retireFull
		r.retireFull = true
		r.retireMu.Unlock()
		if warn {
			r.log.Warn("too many retired child directories; the rest wait for the next start", "max", retireQueueMax)
		}
		return
	}
	r.retireQ = append(r.retireQ, &retireItem{path: dst})
	r.retireMu.Unlock()
	select {
	case r.retireWake <- struct{}{}:
	default:
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// nextRetired takes the first queued tree that is due, or says when the next
// one will be.
func (r *Registry) nextRetired() (*retireItem, time.Duration) {
	r.retireMu.Lock()
	defer r.retireMu.Unlock()
	if len(r.retireQ) < retireQueueMax {
		r.retireFull = false
	}
	now := time.Now()
	wait := time.Duration(-1)
	for i, it := range r.retireQ {
		if d := it.due.Sub(now); d <= 0 {
			r.retireQ = append(r.retireQ[:i:i], r.retireQ[i+1:]...)
			r.retireBusy = it.path
			return it, 0
		} else if wait < 0 || d < wait {
			wait = d
		}
	}
	return nil, wait
}

// retireLoop deletes retired directories, holding no lock of the Registry or
// of a child. Whatever the number of trees, it rests after every pass for as
// long as the pass took, so removal takes at most half of a core.
func (r *Registry) retireLoop() {
	rest := func(d time.Duration) bool {
		select {
		case <-time.After(d):
			return true
		case <-r.ctx.Done():
			return false
		}
	}
	for {
		it, wait := r.nextRetired()
		if it == nil {
			var timer <-chan time.Time
			if wait >= 0 {
				timer = time.After(wait)
			}
			select {
			case <-r.retireWake:
			case <-timer:
			case <-r.ctx.Done():
				return
			}
			continue
		}
		start := time.Now()
		res, err := fsutil.RemoveTreeStep(it.path, fsutil.RemoveBudget{Entries: retireTurnEntries, Deadline: start.Add(retireTurnTime)})
		took := time.Since(start)
		r.retirePasses.Add(1)
		r.retirePassNanos.Add(int64(took))
		if res.Done {
			r.retireMu.Lock()
			r.retireBusy = ""
			r.retireMu.Unlock()
			if it.attempts > 0 {
				r.log.Info("retired child directory removed", "path", it.path)
			}
		} else {
			// Progress: most of what the pass looked at went away without
			// trouble. A tree that grows as fast as it is emptied, or one
			// with entries that cannot go, is not.
			progress := err == nil && res.Removed > 0 && res.Removed*2 >= res.Looked
			var delay time.Duration
			if progress {
				delay = max(took, time.Millisecond)
				it.attempts = 0
			} else {
				if it.attempts == 0 && r.ctx.Err() == nil {
					r.log.Warn("retired child directory is not going away; trying again later", "path", it.path, "err", err)
				}
				delay = min(retireBackoff<<min(it.attempts, 20), retireMaxBackoff)
				it.attempts++
			}
			it.due = time.Now().Add(delay)
			r.retireMu.Lock()
			r.retireQ = append(r.retireQ, it)
			r.retireBusy = ""
			r.retireMu.Unlock()
		}
		if !rest(took) {
			return
		}
	}
}

// PruneRetired queues the retired directories a previous run left behind.
func (r *Registry) PruneRetired() {
	root := r.childRoot()
	if fsutil.CheckPrivateDir(root) != nil {
		return
	}
	ents, _ := os.ReadDir(root)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), retiredPrefix) {
			r.removeRetired(filepath.Join(root, e.Name()))
		}
	}
}

func (c *child) valid() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.validLocked()
}

func (c *child) validLocked() bool {
	return !c.closed && (c.current == nil || c.current(c.name, c.uid, c.revision)) &&
		c.root.Same() && c.serve.Same()
}

// repairTo recreates to/ when its entry was replaced or removed: Warren owns
// that directory, so the child keeps running and gets a fresh one. The
// replaced entry is moved aside and never followed or opened. It reports
// whether a new directory was made, in which case sockets bound in the old
// one are gone.
func (c *child) repairTo(retire func(path string)) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || (c.to != nil && c.to.Same()) {
		return false, nil
	}
	if c.to != nil {
		_ = c.to.Close()
		c.to = nil
	}
	path := filepath.Join(c.path, "to")
	if _, err := os.Lstat(path); err == nil {
		retire(path)
		if _, err := os.Lstat(path); err == nil {
			return false, errors.New("cannot retire the replaced to directory")
		}
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		return false, err
	}
	d, err := fsutil.OpenChildDir(path)
	if err != nil {
		return false, err
	}
	c.to = d
	return true, nil
}

// listenTo binds a socket in the current to/ and returns that directory, so
// a connection accepted later can tell whether the listener's directory is
// still the one in use.
func (c *child) listenTo(name string) (net.Listener, *fsutil.ChildDir, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.validLocked() || c.to == nil || !c.to.Same() {
		return nil, nil, errors.New("child directory is retired or replaced")
	}
	ln, err := c.to.Listen(name)
	if err != nil {
		return nil, nil, err
	}
	return ln, c.to, nil
}

// cleanTo removes the sockets of to/ that keep does not name: ones a
// previous run left in a directory that was reopened.
func (c *child) cleanTo(keep func(name string) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.to == nil || !c.to.Same() {
		return
	}
	for _, name := range c.to.Sockets() {
		if (strings.HasSuffix(name, ".sock") && !keep(name)) || fsutil.PlacingSocket(name) {
			c.to.Remove(name)
		}
	}
}

// toCurrent reports whether dir is still the to/ Warren made and uses. A
// listener bound in an earlier to/ never matches, even after a replacement
// directory took its place at the same path.
func (c *child) toCurrent(dir *fsutil.ChildDir) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && dir != nil && c.to == dir && c.to.Same()
}

func (c *child) removeTo(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.to != nil {
		c.to.Remove(name)
	}
}

func (c *child) dial(ctx context.Context, service, revision string) (*own.Conn, error) {
	c.mu.Lock()
	if revision != c.revision || !c.validLocked() {
		c.mu.Unlock()
		return nil, errors.New("child directory is retired or replaced")
	}
	dialCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := c.serve.Dial(dialCtx, service+".sock")
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	oc := own.Wrap(conn)
	c.streams[oc] = struct{}{}
	c.mu.Unlock()
	c.untrackOnClose(oc)
	return oc, nil
}

// track registers a stream of the child's own for retirement to interrupt.
// The caller keeps owning it, and closes it on an error.
func (c *child) track(conn *own.Conn) error {
	c.mu.Lock()
	if !c.validLocked() {
		c.mu.Unlock()
		return serr(403, "refused", "child directory is retired or replaced")
	}
	c.streams[conn] = struct{}{}
	c.mu.Unlock()
	c.untrackOnClose(conn)
	return nil
}

// untrackOnClose forgets conn when it closes. A handle made by Keep shares
// the connection, so interrupting the registered one reaches its owner.
func (c *child) untrackOnClose(conn *own.Conn) {
	conn.OnClose(func() {
		c.mu.Lock()
		delete(c.streams, conn) // nil once the child closed: deleting is a no-op
		c.mu.Unlock()
	})
}

func (c *child) watch(onChange func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, d := range []*fsutil.ChildDir{c.root, c.serve} {
		if watch := d.Watch(onChange); watch != nil {
			c.watches = append(c.watches, watch)
		}
	}
}

func (c *child) close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	cs := c.streams
	c.streams = nil
	for _, watch := range c.watches {
		_ = watch.Close()
	}
	for _, d := range []*fsutil.ChildDir{c.root, c.to, c.serve} {
		if d != nil {
			_ = d.Close()
		}
	}
	c.mu.Unlock()
	for conn := range cs {
		conn.Interrupt() // its owner closes it
	}
}

func (r *Registry) probeChildren() {
	now := time.Now()
	r.mu.Lock()
	if now.Before(r.nextProbe) {
		r.mu.Unlock()
		return
	}
	r.nextProbe = now.Add(2 * time.Second)
	children := make([]*child, 0, len(r.children))
	for _, c := range r.children {
		children = append(children, c)
	}
	r.mu.Unlock()
	for _, c := range children {
		r.probeChild(c)
	}
}

func (r *Registry) probeChild(c *child) {
	r.mu.Lock()
	var services []*local
	for _, l := range r.locals {
		if l.child == c {
			services = append(services, l)
		}
	}
	r.mu.Unlock()
	for _, l := range services {
		conn, err := c.dial(r.ctx, l.spec.ID, l.childSpec)
		if err == nil {
			_ = conn.Close()
		}
		r.mu.Lock()
		if r.locals[l.id] == l && l.run != (err == nil) {
			l.run = err == nil
			r.bump(true)
		}
		r.mu.Unlock()
	}
}
