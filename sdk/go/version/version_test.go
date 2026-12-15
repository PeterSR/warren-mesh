package version

import (
	"fmt"
	"runtime/debug"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/semver"
)

func info(settings ...debug.BuildSetting) func() (*debug.BuildInfo, bool) {
	return func() (*debug.BuildInfo, bool) { return &debug.BuildInfo{Settings: settings}, true }
}

func TestCompose(t *testing.T) {
	rev := debug.BuildSetting{Key: "vcs.revision", Value: "0123456789abcdef"}
	when := debug.BuildSetting{Key: "vcs.time", Value: "2026-12-05T17:08:04Z"}
	tagged := func(settings ...debug.BuildSetting) func() (*debug.BuildInfo, bool) {
		return func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Version: "v0.1.1"}, Settings: settings}, true
		}
	}
	for _, c := range []struct {
		name, channel, pre string
		read               func() (*debug.BuildInfo, bool)
		want               string
	}{
		{"release", "release", "", info(rev), "0.1.1"},
		{"release candidate", "release", "rc.1", info(rev), "0.1.1-rc.1"},
		// A build from the module cache by a third party records the module
		// version and no VCS settings (a go install of a version is no longer
		// a supported way to get a Warren program, but compose still handles it).
		{"module cache build of the tag", "dev", "", func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Version: "v0.1.1"}}, true
		}, "0.1.1"},
		{"module cache build of another version", "dev", "", func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Version: "v0.1.0"}}, true
		}, "0.1.1-dev"},
		// Go 1.24 stamps the tag on a plain build of a checkout at the tag, with
		// the revision: that build is not the release.
		{"build of the tagged commit", "dev", "", tagged(rev, when), "0.1.1-dev.20261205170804.g0123456"},
		{"module version without vcs", "dev", "", tagged(), "0.1.1"},
		{"dev with commit", "dev", "", info(rev), "0.1.1-dev.0.g0123456"},
		{"dev with commit time", "dev", "", info(rev, when), "0.1.1-dev.20261205170804.g0123456"},
		{"dev dirty", "dev", "", info(rev, when, debug.BuildSetting{Key: "vcs.modified", Value: "true"}), "0.1.1-dev.20261205170804.dirty.g0123456"},
		{"dev without vcs", "dev", "", info(), "0.1.1-dev"},
		{"dev without build info", "dev", "", func() (*debug.BuildInfo, bool) { return nil, false }, "0.1.1-dev"},
	} {
		if got := compose("0.1.1", c.channel, c.pre, c.read); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// A development build's version is valid semver and orders below the release
// it works towards and above the one before it, which is what the downgrade
// check and the preset comparison rely on.
func TestDevVersionOrders(t *testing.T) {
	// The neighbours are derived from Release so the test survives a bump.
	cur, err := semver.Parse(Release)
	if err != nil {
		t.Fatal(err)
	}
	next := fmt.Sprintf("%d.%d.%d", cur.Major, cur.Minor, cur.Patch+1)
	var prev string
	switch {
	case cur.Patch > 0:
		prev = fmt.Sprintf("%d.%d.%d", cur.Major, cur.Minor, cur.Patch-1)
	case cur.Minor > 0:
		prev = fmt.Sprintf("%d.%d.0", cur.Major, cur.Minor-1)
	case cur.Major > 0:
		prev = fmt.Sprintf("%d.0.0", cur.Major-1)
	default:
		t.Fatalf("Release %s has no earlier release to compare against", Release)
	}
	dev := compose(Release, "dev", "", info(debug.BuildSetting{Key: "vcs.revision", Value: "0123456789"}))
	rc := compose(Release, "release", "rc.1", info())
	for _, c := range []struct {
		a, b string
		want int
	}{
		{dev, Release, -1}, {dev, prev, 1}, {dev, next, -1},
		{dev, rc, -1}, {rc, Release, -1}, {rc, dev, 1},
	} {
		got, err := semver.CompareStrings(c.a, c.b)
		if err != nil || got != c.want {
			t.Errorf("%s vs %s: %d %v, want %d", c.a, c.b, got, err, c.want)
		}
	}
	// Dev builds order by commit time, not hash, and a modified tree is not
	// above the clean build of its commit.
	at := func(hash, ts string, dirty bool) string {
		set := []debug.BuildSetting{{Key: "vcs.revision", Value: hash}, {Key: "vcs.time", Value: ts}}
		if dirty {
			set = append(set, debug.BuildSetting{Key: "vcs.modified", Value: "true"})
		}
		return compose(Release, "dev", "", info(set...))
	}
	// A build with no commit time sorts below every timed one.
	untimed := compose(Release, "dev", "", info(debug.BuildSetting{Key: "vcs.revision", Value: "ffffffffff"}))
	if c, err := semver.CompareStrings(untimed, at("0000001bbbb", "2026-12-05T11:00:00Z", false)); err != nil || c != -1 {
		t.Errorf("an untimed dev build is not below a timed one: %d %v", c, err)
	}
	older := at("f000000aaaa", "2026-12-05T10:00:00Z", false)
	newer := at("0000001bbbb", "2026-12-05T11:00:00Z", false)
	for _, c := range []struct {
		a, b string
		want int
	}{
		{older, newer, -1}, {newer, older, 1},
		{at("0000001bbbb", "2026-12-05T11:00:00Z", true), newer, -1},
		{at("0000001bbbb", "2026-12-05T11:00:00Z", true), older, 1},
	} {
		got, err := semver.CompareStrings(c.a, c.b)
		if err != nil || got != c.want {
			t.Errorf("%s vs %s: %d %v, want %d", c.a, c.b, got, err, c.want)
		}
	}
	// A dev build can take its own release candidate, and the candidate
	// is not a downgrade from the dev build.
	if _, err := semver.Parse(Release); err != nil {
		t.Fatal(err)
	}
}

// The test binary is not a release build.
func TestTestBuildIsDev(t *testing.T) {
	if Version == Release {
		t.Fatalf("a development build reports the release version %s", Version)
	}
}

// Presets are looked up in the release a development build works towards, and
// in the exact version of a release build, candidates included.
func TestPublished(t *testing.T) {
	for _, c := range []struct{ version, channel, want string }{
		{"0.1.1-dev.20261205170804.g0123456", "dev", "0.1.1"},
		{"0.1.1", "dev", "0.1.1"},
		{"0.1.1", "release", "0.1.1"},
		{"0.1.1-rc.1", "release", "0.1.1-rc.1"},
	} {
		if got := published("0.1.1", c.version, c.channel); got != c.want {
			t.Errorf("%s (%s): %s, want %s", c.version, c.channel, got, c.want)
		}
	}
}
