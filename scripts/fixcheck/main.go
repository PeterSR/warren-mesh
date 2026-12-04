// Command fixcheck shows that the tests of a fix need the fix.
//
//	go run ./scripts/fixcheck <commit>
//
// A commit that fixes a bug and adds a test is only as good as the test: one
// that passes without the fix guards nothing. fixcheck checks the commit out
// in a temporary worktree and runs the Test and Fuzz functions the commit
// added or changed with the fix in place first: one that fails there is
// BROKEN, and nothing it does afterwards counts. Then it puts the parent's
// version back of every non-test .go file the commit changed (and removes
// the ones it added) and runs them again. Files of a package that
// scripts/layerlint/layers.txt marks test-only are test code and stay as the
// commit has them. Benchmarks are ignored. Each prints as FAILS (the test needs the fix: it fails without
// it), DOES NOT BUILD (the package does not compile without the fix, which
// is weaker: the test needs a name the fix adds, and was not shown to fail),
// PASSES (it does not need the fix), or SKIPPED (it proved nothing either
// way: a test in a file built for another platform is SKIPPED, not run). A
// package that fails although every test named passed (a leak that TestMain
// found) counts as FAILS for those tests. The exit status is 1 if any
// test PASSES, is BROKEN or did not run, if every test was skipped, or if there was
// nothing to run, and 2 if fixcheck itself failed.
//
// What it does not see: a helper in a _test.go file that a test uses is not
// a test, so a commit that changes only a helper selects nothing. Changes to
// files that are not Go (testdata, go.mod, embedded files) stay as the
// commit has them. It is a tool for the audit of a fix and does not run in
// CI; if it ever does, the checkout needs the commit and its parent
// (fetch-depth: 2).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
)

func main() {
	race := flag.Bool("race", false, "run the tests with the race detector")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: go run ./scripts/fixcheck [-race] <commit>")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	repo, err := repoRoot(ctx, ".")
	if err != nil {
		fmt.Fprintln(os.Stderr, "fixcheck:", err)
		os.Exit(2)
	}
	res, err := check(ctx, repo, flag.Arg(0), options{race: *race})
	if err != nil {
		fmt.Fprintln(os.Stderr, "fixcheck:", err)
		os.Exit(2)
	}
	fmt.Print(res.report())
	if res.bad() {
		os.Exit(1)
	}
}
