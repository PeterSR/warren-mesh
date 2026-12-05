package version

import (
	"runtime/debug"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/semver"
)

func info(settings ...debug.BuildSetting) func() (*debug.BuildInfo, bool) {
	return func() (*debug.BuildInfo, bool) { return &debug.BuildInfo{Settings: settings}, true }
}

func TestCompose(t *testing.T) {
	rev := debug.BuildSetting{Key: "vcs.revision", Value: "0123456789abcdef"}
	for _, c := range []struct {
		name, channel, pre string
		read               func() (*debug.BuildInfo, bool)
		want               string
	}{
		{"release", "release", "", info(rev), "0.1.1"},
		{"release candidate", "release", "rc.1", info(rev), "0.1.1-rc.1"},
		{"go install of the tag", "dev", "", func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Version: "v0.1.1"}}, true
		}, "0.1.1"},
		{"go install of another version", "dev", "", func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Version: "v0.1.0"}}, true
		}, "0.1.1-dev"},
		{"dev with commit", "dev", "", info(rev), "0.1.1-dev.g0123456"},
		{"dev dirty", "dev", "", info(rev, debug.BuildSetting{Key: "vcs.modified", Value: "true"}), "0.1.1-dev.g0123456.dirty"},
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
	dev := compose(Release, "dev", "", info(debug.BuildSetting{Key: "vcs.revision", Value: "0123456789"}))
	rc := compose(Release, "release", "rc.1", info())
	for _, c := range []struct {
		a, b string
		want int
	}{
		{dev, Release, -1}, {dev, "0.1.0", 1}, {dev, "0.1.2", -1},
		{dev, rc, -1}, {rc, Release, -1}, {rc, dev, 1},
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
		{"0.1.1-dev.g0123456", "dev", "0.1.1"},
		{"0.1.1", "dev", "0.1.1"},
		{"0.1.1", "release", "0.1.1"},
		{"0.1.1-rc.1", "release", "0.1.1-rc.1"},
	} {
		if got := published("0.1.1", c.version, c.channel); got != c.want {
			t.Errorf("%s (%s): %s, want %s", c.version, c.channel, got, c.want)
		}
	}
}
