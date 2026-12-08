// Package version is the release of everything in this repository that
// ships together: warren, its first-party plugins and this SDK. A plugin
// built from this repository reports it in its handshakes.
package version

import (
	"runtime/debug"
	"time"
)

// Release is the release this source is, or is working towards (semver
// MAJOR.MINOR.PATCH, never a pre-release). The peer protocols and plugin
// contracts have their own versions, which change much less often. Cutting a
// release sets it to the tag's core without its v; a release candidate's
// suffix is stamped at build time (prerelease), not kept here, so a
// development build always sorts below every candidate of its release.
const Release = "0.1.1"

// channel is "release" in the builds the release workflow makes, which stamps
// it and prerelease with -ldflags "-X github.com/warren-mesh/warren-mesh/sdk/go/version.channel=release
// -X github.com/warren-mesh/warren-mesh/sdk/go/version.prerelease=rc.1". Any other build is a
// development build.
var channel = "dev"

// prerelease is the tag's pre-release part (for example "rc.1") in a release
// build, empty for a final release.
var prerelease = ""

// Version is the version a binary reports. A release build says Release, plus
// "-" and the pre-release for a candidate. Any other build is older than all
// of those and says so, for example 0.1.1-dev.20261205170804.g1a2b3c4 (the commit time, then the
// short hash, with .dirty before the hash for a modified tree): "dev" sorts before
// "rc", and the suffix is a semver pre-release (no build metadata, which
// bundle and preset versions refuse). A build from a module cache without VCS
// settings (a third party building a tagged version) is that release; a
// `go install module@version` build is no longer a supported way to get a Warren
// program, because the modules carry replace directives. Releases come from
// goreleaser and install.sh.
var Version = compose(Release, channel, prerelease, debug.ReadBuildInfo)

// Published is the release whose presets and bundles a named preset is
// fetched from: this binary's release, or for a development build the
// release it works towards (which may not be published yet).
var Published = published(Release, Version, channel)

func published(release, version, channel string) string {
	if channel == "release" {
		return version
	}
	return release
}

func compose(release, channel, pre string, read func() (*debug.BuildInfo, bool)) string {
	if channel == "release" {
		if pre != "" {
			return release + "-" + pre
		}
		return release
	}
	v := release + "-dev"
	info, ok := read()
	if !ok {
		return v
	}
	var rev, when string
	var dirty bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.time":
			when = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	// A build from a module cache records the module version and no VCS
	// settings. Since Go 1.24 a plain build in a checkout at the tag
	// records the tag as the main module version too, but with the revision,
	// so the revision is what tells a build of the tag's source from the tag.
	if rev == "" {
		if info.Main.Version == "v"+release {
			return release
		}
		return v
	}
	// The commit time comes first so dev builds order by age, not by hash:
	// semver orders the pre-release identifiers one by one. "g" keeps an
	// all-digit short hash from being a numeric identifier, which semver
	// forbids a leading zero in. A modified tree puts "dirty" before the hash,
	// so it sorts below the clean build of its commit, never above it.
	// Without a commit time the identifier is 0, which sorts below any timed
	// build (a number sorts by value, and a time has 14 digits).
	stamp := "0"
	if t, err := time.Parse(time.RFC3339, when); err == nil {
		stamp = t.UTC().Format("20060102150405")
	}
	v += "." + stamp
	if dirty {
		v += ".dirty"
	}
	v += ".g" + rev[:min(7, len(rev))]
	return v
}
