# Close leak check: cause, fix, numbers

## Cause

TestCloseJoinsEverythingTheDaemonStarted scans every goroutine that started
during the test and fails if one still has a frame in internal/daemon, mesh,
peer or httpx after Close returned. Close returns when d.wg.Wait returns, and
Wait is released by the last wg.Done. Every counted goroutine was written as

    go func() { defer d.wg.Done(); f() }()

so the Done is the goroutine's last act and runs in a closure of the
caller's own package. Between Done and the goroutine's exit that closure is
still on its stack, and a snapshot taken right after Wait can land there.
From the outside a frame of (*Daemon).spawn.func1 "unwinding past its Done"
cannot be told from one that is still working, so the scan either flags it
(the CI failure: a goroutine finishing d.wg.Done) or needs a loose
exemption. The earlier exemptions (goroutines created from a _test.go file,
and anything with (*Daemon).tracked.func1 on its stack) were that looseness:
the tracked one also hid a request handler that really was still running.

The same pattern is in mesh (spawn), peer (spawn, counted, the session
watcher, the AfterFunc closure), so the mesh and peer checks had the same
hole.

## Fix

New lib package internal/joined holds the whole goroutine body, Done
included: joined.Go(wg, f) and joined.Handler(wg, enter, h). The caller still
does wg.Add (under its own lock, as before). Once f returns, the only frames
left on the goroutine are joined's, which no scan lists, so a daemon, mesh,
peer or httpx frame on a goroutine after Wait is always real work. The scan
is therefore exact with no sleep, retry or looser match, and the
(*Daemon).tracked.func1 exemption is removed from the test (the created-by
test file exemption stays: those are the test's own goroutines).

Changes: daemon spawn and tracked, mesh spawn, peer spawn, counted, the
session watcher, and the session's AfterFunc closure (now a joined.Go
goroutine waiting on the session context, same effect). The refusal path
(503 while closing) now runs in joined.Handler and touches nothing of the
daemon's. internal/joined is registered as lib in layerlint.

Test: internal/joined TestGoLeavesNoCallerFrameAfterWait checks 2000 rounds of
8 goroutines that no frame of the caller outlives Wait; the handler test
covers counting and refusal.

## Reproduction numbers

The flake did not reproduce on this machine at all (the fork run log named in
the task is no longer listed by gh; the only failed wg-core run, 47944275100,
failed a different test, TestStoreViewNameFilter):

Before (a156500, -race, TestClose... only):
- 3 x -count=500, normal: 0 failures of 1500
- GOMAXPROCS=1 taskset -c 0, -count=500: 0 of 500
- GOMAXPROCS=1 taskset -c 0 with 4 busy loops on the same CPU, -count=300: 0 of 300

After (this branch): normal -count=500 x2 and GOMAXPROCS=1 taskset -c 0
-count=500: 0 of 1500.

So the numbers do not show a before/after delta locally; the claim rests on
the construction above (the post-Done frame is now outside the scanned
packages), which the joined test checks directly, and on the fork CI and
nightly history. The window is a few instructions wide and the stack dump
stops the world, which is why local reproduction is so rare. Note: the stress
tool is not installed here, so CPU pressure was busy loops pinned to the same
CPU.
