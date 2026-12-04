package daemon

import (
	"strconv"
	"time"
)

// Full passes. Several steps of the daemon skip their work when a key says
// nothing they read has changed: the reconciler's fingerprint of the object
// set (d.seen), the store API's distributionsFresh, the served-set key
// (namedKey), and the references key of the artifact collector (refsGen). Each
// key lists its inputs by hand, and an input nobody listed (a file another
// process writes, a new kind of upload) is then not noticed: the step is
// stuck until some listed input happens to move.
//
// So the keys are an optimisation and never the only thing standing between
// a change and its effect. One mechanism makes that so: the loop advances a
// pass epoch every fullEvery ticks, and the epoch is part of every key. When
// it moves, every key differs from the one stored, every skipping step runs
// in full, and the new key is stored with the new epoch. A forgotten input
// therefore costs at most fullEvery * loopTick (20 s) of delay, never a
// stuck state. A new key added to the daemon has to include passKey in what
// it compares; there is nothing else to wire up, and no counter of its own.
//
// What is not covered, on purpose: a verdict cache keyed by the identity of
// the content it judged (the bundle digest and the trust set), and the
// per-Child, per-Service and secret-delivery records, which store what was
// applied and are compared with the desired value on every pass, so they hold
// no list of inputs.

// defaultLoopTick is the pace of the daemon's loop; defaultFullEvery is how
// many ticks pass between full passes, which makes the delay bound 20 s.
// Config.LoopTick and Config.FullEvery override them for tests.
const (
	defaultLoopTick  = 2 * time.Second
	defaultFullEvery = 10
)

func (d *Daemon) loopTick() time.Duration {
	if d.cfg.LoopTick > 0 {
		return d.cfg.LoopTick
	}
	return defaultLoopTick
}

func (d *Daemon) fullEvery() int {
	if d.cfg.FullEvery > 0 {
		return d.cfg.FullEvery
	}
	return defaultFullEvery
}

// advanceFullPass is called by the loop at the top of each tick. Every
// fullEvery ticks (counted by the time since the last full pass, so a burst
// of wake-ups does not postpone the pass) it moves the epoch.
func (d *Daemon) advanceFullPass(now time.Time) {
	if d.lastFull.IsZero() {
		d.lastFull = now
		return
	}
	if now.Sub(d.lastFull) >= time.Duration(d.fullEvery())*d.loopTick() {
		d.lastFull = now
		d.passEpoch.Add(1)
	}
}

// passKey is the part of every change-detection key that forces a full pass:
// compare it as part of the key, never instead of the key.
func (d *Daemon) passKey() string { return strconv.FormatUint(d.passEpoch.Load(), 10) }
