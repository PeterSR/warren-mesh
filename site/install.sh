#!/bin/sh
# Installs warren from the latest GitHub release.
#
#   curl -fsSL https://warren-mesh.github.io/warren-mesh/install.sh | sh
#   curl -fsSL https://warren-mesh.github.io/warren-mesh/install.sh | sh -s -- --node laptop
#
# It downloads warren for this machine and the release's checksums.txt, checks
# the binary against the checksums, and puts it in ~/.local/bin. When cosign is
# installed, it also checks that checksums.txt was signed by this repository's
# release workflow. Arguments after `--` are passed to `warren node install`, which
# then fetches and checks the rest of the programs itself.
#
# WARREN_BIN_DIR    where to put warren (default ~/.local/bin)
# WARREN_VERSION    a release tag such as v0.1.0 (default: the latest release)
# WARREN_BASE_URL   where the release files are (default: GitHub releases)
# WARREN_REQUIRE_SIGNATURE=1  fail unless cosign is installed and the signature checks
#
# Without cosign only the checksum is checked, and checksums.txt comes from the
# same place as the binary. To check the signature as well, install cosign and
# run again with WARREN_REQUIRE_SIGNATURE=1, or verify the binary afterwards with
#   gh attestation verify ~/.local/bin/warren --repo warren-mesh/warren-mesh
#
# The whole script is one function called on its last line, so a download cut
# short runs nothing.

set -eu

repo=warren-mesh/warren-mesh

say() { printf 'warren-install: %s\n' "$*" >&2; }
die() {
	say "$*"
	exit 1
}

main() {
	bin_dir=${WARREN_BIN_DIR:-"$HOME/.local/bin"}
	version=${WARREN_VERSION:-}

	if [ -n "${WARREN_BASE_URL:-}" ]; then
		base=$WARREN_BASE_URL
	elif [ -n "$version" ]; then
		base="https://github.com/$repo/releases/download/$version"
	else
		base="https://github.com/$repo/releases/latest/download"
	fi

	case "$(uname -s)" in
	Linux) os=linux ;;
	Darwin) os=darwin ;;
	*) die "this script supports Linux and macOS; on Windows download warren-windows-*.exe from https://github.com/$repo/releases" ;;
	esac
	case "$(uname -m)" in
	x86_64 | amd64) arch=amd64 ;;
	aarch64 | arm64) arch=arm64 ;;
	*) die "no release build for $(uname -m)" ;;
	esac
	name="warren-$os-$arch"

	if command -v curl >/dev/null 2>&1; then
		fetch() { curl -fsSL --retry 3 -o "$2" "$1"; }
	elif command -v wget >/dev/null 2>&1; then
		fetch() { wget -q -O "$2" "$1"; }
	else
		die "needs curl or wget"
	fi
	if command -v sha256sum >/dev/null 2>&1; then
		sha256() { sha256sum "$1" | cut -d' ' -f1; }
	elif command -v shasum >/dev/null 2>&1; then
		sha256() { shasum -a 256 "$1" | cut -d' ' -f1; }
	else
		die "needs sha256sum or shasum"
	fi

	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT

	say "downloading $name from $base"
	fetch "$base/$name" "$tmp/$name" || die "could not download $base/$name"
	fetch "$base/checksums.txt" "$tmp/checksums.txt" || die "could not download $base/checksums.txt"

	want=$(awk -v n="$name" '$2 == n || $2 == "*" n { print $1 }' "$tmp/checksums.txt")
	[ -n "$want" ] || die "checksums.txt has no entry for $name"
	got=$(sha256 "$tmp/$name")
	[ "$got" = "$want" ] || die "checksum mismatch for $name: expected $want, got $got"
	say "checksum ok"

	if command -v cosign >/dev/null 2>&1; then
		fetch "$base/checksums.txt.sigstore.json" "$tmp/checksums.txt.sigstore.json" ||
			die "could not download the checksums signature"
		cosign verify-blob "$tmp/checksums.txt" --bundle "$tmp/checksums.txt.sigstore.json" \
			--certificate-identity-regexp "^https://github.com/$repo/\.github/workflows/release\.yml@refs/tags/v" \
			--certificate-oidc-issuer https://token.actions.githubusercontent.com >/dev/null 2>&1 ||
			die "the signature on checksums.txt does not verify"
		say "signature ok"
	elif [ "${WARREN_REQUIRE_SIGNATURE:-}" = 1 ]; then
		die "WARREN_REQUIRE_SIGNATURE=1, but cosign is not installed"
	else
		say "cosign not found: only the checksum was checked, against checksums.txt from the same place as the binary"
		say "to check the signature too, install cosign and run again with WARREN_REQUIRE_SIGNATURE=1,"
		say "or run: gh attestation verify \"$bin_dir/warren\" --repo $repo"
	fi

	mkdir -p "$bin_dir"
	chmod 0755 "$tmp/$name"
	mv -f "$tmp/$name" "$bin_dir/warren"
	say "installed $bin_dir/warren ($("$bin_dir/warren" version))"

	case ":$PATH:" in
	*":$bin_dir:"*) ;;
	*) say "$bin_dir is not on your PATH; add it, for example: export PATH=\"$bin_dir:\$PATH\"" ;;
	esac

	if [ "$#" -gt 0 ]; then
		say "running: warren node install $*"
		# exec skips the EXIT trap, so clean up first.
		rm -rf "$tmp"
		trap - EXIT
		exec "$bin_dir/warren" node install "$@"
	fi
}

main "$@"
