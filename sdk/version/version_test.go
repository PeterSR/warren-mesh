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
		name, channel string
		read          func() (*debug.BuildInfo, bool)
		want          string
	}{
		{"release", "release", info(rev), "0.1.1"},
		{"dev with commit", "dev", info(rev), "0.1.1-dev.g0123456"},
		{"dev dirty", "dev", info(rev, debug.BuildSetting{Key: "vcs.modified", Value: "true"}), "0.1.1-dev.g0123456.dirty"},
		{"dev without vcs", "dev", info(), "0.1.1-dev"},
		{"dev without build info", "dev", func() (*debug.BuildInfo, bool) { return nil, false }, "0.1.1-dev"},
	} {
		if got := compose("0.1.1", c.channel, c.read); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// A development build's version is valid semver and orders below the release
// it works towards and above the one before it, which is what the downgrade
// check and the preset comparison rely on.
func TestDevVersionOrders(t *testing.T) {
	dev := compose(Release, "dev", info(debug.BuildSetting{Key: "vcs.revision", Value: "0123456789"}))
	for other, want := range map[string]int{Release: -1, "0.1.0": 1, "0.1.2": -1} {
		c, err := semver.CompareStrings(dev, other)
		if err != nil || c != want {
			t.Errorf("%s vs %s: %d %v, want %d", dev, other, c, err, want)
		}
	}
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
