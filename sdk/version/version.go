// Package version is the release of everything in this repository that
// ships together: warren, its first-party plugins and this SDK. A plugin
// built from this repository reports it in its handshakes.
package version

import "runtime/debug"

// Release is the release this source is, or is working towards (semver). The
// peer protocols and plugin contracts have their own versions, which change
// much less often. Cutting a release sets it to the tag without its v.
const Release = "0.1.1"

// channel is "release" in the builds the release workflow makes (it stamps
// it with -ldflags "-X github.com/warren-mesh/warren-mesh/sdk/version.channel=release").
// Any other build is a development build.
var channel = "dev"

// Version is the version a binary reports. A release build says exactly
// Release. Any other build is older than that release and says so, for
// example 0.1.1-dev.g1a2b3c4, so it cannot be mistaken for the tag. The
// suffix is a semver pre-release (no build metadata, which bundle and preset
// versions refuse), so version comparison orders it below Release.
var Version = compose(Release, channel, debug.ReadBuildInfo)

func compose(release, channel string, read func() (*debug.BuildInfo, bool)) string {
	if channel == "release" {
		return release
	}
	v := release + "-dev"
	info, ok := read()
	if !ok {
		return v
	}
	var rev string
	var dirty bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if rev == "" {
		return v
	}
	// "g" keeps an all-digit short hash from being a numeric identifier,
	// which semver forbids a leading zero in.
	v += ".g" + rev[:min(7, len(rev))]
	if dirty {
		v += ".dirty"
	}
	return v
}
