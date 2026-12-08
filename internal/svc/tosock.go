package svc

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

type toSock struct {
	ln  net.Listener
	dir *fsutil.ChildDir // the child's to/ the listener is bound in
	wantTo
}

type wantTo struct {
	from   origin
	target string
	key    string
}

func (r *Registry) toLoop() {
	for {
		r.mu.Lock()
		ch := r.changed
		r.mu.Unlock()
		r.syncTo()
		select {
		case <-ch:
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *Registry) warnOnce(key, msg string, args ...any) {
	r.mu.Lock()
	seen := r.warned[key]
	r.warned[key] = true
	r.mu.Unlock()
	if !seen {
		r.log.Warn(msg, args...)
	}
}

func (r *Registry) syncTo() {
	r.toMu.Lock()
	defer r.toMu.Unlock()
	want := map[string]wantTo{}
	dirs := map[string]bool{}
	var kids []*child
	renewed := map[*child]bool{} // children whose to/ was recreated
	var repairErrs []error
	adminDir := filepath.Join(r.cfg.RuntimeDir, "admin", "to")
	r.mu.Lock()
	if !r.closed {
		entries := r.entriesLocked(r.selfName())
		add := func(dir string, from origin, rules selector.PeerRules, pin string) {
			if from.child == nil {
				dirs[dir] = true
			}
			n := 0
			for _, e := range entries {
				if !validNode(e.Node) || (from.service != nil && e.key == r.node.Self() && e.child == "" && e.Name == from.service.id) {
					continue
				}
				p := filepath.Join(dir, e.Address+".sock")
				if len(p) > platform.MaxSunPath || (from.name() != Reserved && !r.reaches(rules, pin, e)) {
					continue
				}
				want[p] = wantTo{from: from, target: e.Address, key: e.key}
				n++
				if n == MaxToSockets {
					break
				}
			}
		}
		add(adminDir, origin{}, nil, "")
		for _, l := range r.locals {
			if l.child != nil {
				continue
			}
			dir := filepath.Join(l.dir, "to")
			dirs[dir] = true // also clear stale sockets when opting out
			if l.spec.ToSockets {
				add(dir, origin{service: l}, l.spec.Reach, l.spec.ServiceName)
			}
		}
		for _, c := range r.children {
			if c.valid() {
				fresh, err := c.repairTo(r.retirePath)
				if err != nil {
					repairErrs = append(repairErrs, err)
					continue
				}
				renewed[c] = fresh
				kids = append(kids, c)
				add(filepath.Join(c.path, "to"), origin{child: c}, c.reach, "")
			}
		}
	}
	r.mu.Unlock()
	for _, err := range repairErrs {
		r.warnOnce("to repair "+err.Error(), "cannot recreate to/", "err", err)
	}
	for p, ts := range r.tos {
		if w, ok := want[p]; !ok || w != ts.wantTo || renewed[ts.from.child] {
			_ = ts.ln.Close()
			if c := ts.from.child; c != nil && !renewed[c] {
				c.removeTo(filepath.Base(p))
			}
			delete(r.tos, p)
		}
	}
	for _, c := range kids {
		dir := filepath.Join(c.path, "to")
		c.cleanTo(func(name string) bool { _, ok := want[filepath.Join(dir, name)]; return ok })
	}
	for dir := range dirs {
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range ents {
			p := filepath.Join(dir, e.Name())
			if _, ok := want[p]; !ok && (strings.HasSuffix(e.Name(), ".sock") || fsutil.PlacingSocket(e.Name())) && e.Type()&os.ModeSocket != 0 {
				_ = os.Remove(p)
			}
		}
	}
	for p, w := range want {
		if r.tos[p] != nil {
			continue
		}
		var ln net.Listener
		var dir *fsutil.ChildDir
		var err error
		if c := w.from.child; c != nil {
			ln, dir, err = c.listenTo(filepath.Base(p))
		} else if err = os.MkdirAll(filepath.Dir(p), 0o700); err == nil {
			// The file appearing is what tells a caller the target can be
			// dialled, so it must not appear before the socket listens.
			ln, err = fsutil.ListenUnix(p)
		}
		if err != nil {
			r.warnOnce("listen "+p, "cannot make to/ socket", "path", p, "err", err)
			continue
		}
		ts := &toSock{ln: ln, dir: dir, wantTo: w}
		r.tos[p] = ts
		go r.acceptTo(ts)
	}
}

func (r *Registry) acceptTo(ts *toSock) {
	for {
		c, err := ts.ln.Accept()
		if err != nil {
			return
		}
		go r.serveTo(ts, own.Wrap(c))
	}
}

// serveTo turns a connection to a to/ socket into a stream.
func (r *Registry) serveTo(ts *toSock, c *own.Conn) {
	defer c.CloseUnlessKept()
	_, host := splitNode(strings.SplitN(ts.target, "@", 2)[1])
	if r.keyOf(host) != ts.key {
		return
	}
	if c := ts.from.child; c != nil && !c.toCurrent(ts.dir) {
		return // to/ was replaced: this listener is about to be dropped
	}
	if l := ts.from.service; l != nil {
		r.mu.Lock()
		enabled := l.spec.ToSockets
		r.mu.Unlock()
		if !enabled {
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	sid := newStreamID()
	conn, err := r.open(ctx, ts.from, ts.target, "", sid)
	cancel()
	if err != nil {
		r.log.Debug("to/ stream failed", "caller", ts.from.name(), "target", ts.target, "err", err)
		return
	}
	defer conn.CloseUnlessKept()
	r.pipe(sid, "origin", c.Keep(), conn.Keep())
}
