# Releasing

A release is a `v*` tag. Pushing one runs [.github/workflows/release.yml](.github/workflows/release.yml):

1. **test** runs the checks of `test.yml` on the tagged commit; nothing is published if they fail.
2. **release** builds with goreleaser ([.goreleaser.yaml](.goreleaser.yaml)) and creates a
   **draft** GitHub release with:
   - the binaries `warren`, `warren-exec`, `warren-link-tcp`, `warren-link-ssh`,
     `warren-link-wireguard-netstack`, `warren-tailscale` and `warren-update`
     for linux, darwin and windows on amd64 and arm64, and `warren-systemd`
     for linux, each named `<binary>-<os>-<arch>` (`.exe` on Windows), which is
     the URL the presets name;
   - an SPDX SBOM for each binary;
   - `checksums.txt`, signed with cosign keyless (`checksums.txt.sigstore.json`);
   - notes taken from the version's `CHANGELOG.md` section;
   - a build provenance attestation for the binaries.

   `warren` is built with the trusted release public keys (below), and the job checks that it
   reports them (`warren preset keys`).
3. **sign** runs in the GitHub Environment `release`, so it waits for the environment's reviewer.
   It downloads the binaries from the draft, checks `checksums.txt` and its cosign signature, and
   runs [scripts/release/sign](scripts/release/sign) (`go run ./scripts/release/sign`) with the released `warren` for linux
   amd64 to make and sign with minisign:
   - the presets `linux-systemd`, `linux-exec`, `darwin-exec`, `windows-exec` and `minimal` for
     every platform they cover, `<preset>-<os>-<arch>.yaml` and `.yaml.minisig`;
   - a release bundle per platform, `warren-<version>-<os>-<arch>.tar.gz` and `.tar.gz.minisig`:
     the platform's default preset and the binaries it names, for `warren node install --bundle`
     without network access.

   Every signature is then verified by the same `warren` with only its built-in keys, so a
   signing key the release does not trust fails the job before anything is uploaded. The job
   adds the files to the draft and attests them.

The release stays a draft until the maintainer publishes it.

## Release keys

Warren trusts a preset, a release bundle or a core upgrade only when a minisign key it trusts
signed it. Release builds have their trusted keys built in; a developer build has
none and trusts keys only through `--trust-key` and Node `trust.keys`.

The keys are numbered. In the repository settings:

| Name | Kind | Holds |
|---|---|---|
| `WARREN_RELEASE_PUBLIC_KEY_<n>` | repository variable | the public key line of key `n` (`RW...`, the second line of a minisign `.pub` file), or its `ed25519:` form |
| `WARREN_RELEASE_TRUSTED_INDEXES` | repository variable | the keys this release trusts, such as `1,2` |
| `WARREN_RELEASE_SIGNING_INDEX` | repository variable | the key that signs, such as `1`; it must be among the trusted ones |
| `WARREN_RELEASE_PRIVATE_KEY_<n>` | secret of the `release` environment | the private key text of key `n` |

[scripts/release/keys](scripts/release/keys) (`go run ./scripts/release/keys`) turns the variables into the list that
goreleaser passes to the linker as
`-X github.com/warren-mesh/warren-mesh/internal/bundle.trustedReleaseKeys=<k1>,<k2>`. It refuses a
malformed key, a key listed twice and a signing key that is not trusted. The list in the source
(`releaseKeys` in `internal/bundle/trust.go`) stays empty.

To make a key, on a machine you trust, with a `warren` of any build:

```bash
warren preset keygen --out release-<n>.key
```

It prints the public key line and the `ed25519:` form, and writes the `ed25519:` form to `release-<n>.key.pub`. Put the public line in
`WARREN_RELEASE_PUBLIC_KEY_<n>` and the whole contents of `release-<n>.key` in the environment
secret `WARREN_RELEASE_PRIVATE_KEY_<n>`, then keep the file offline or delete it. The key file is
unencrypted: never commit it, paste it into an issue or pass it on a command line.

### Rotation

Binaries of one release must be able to verify the next one, because a Warren upgrade checks the
new release with the running binary's keys. So a key is trusted one release before it signs:

1. While key `N` signs, releases trust `N` and `N+1`: `WARREN_RELEASE_SIGNING_INDEX=N`,
   `WARREN_RELEASE_TRUSTED_INDEXES=N,N+1`. Both keys exist; only `N`'s private half is used.
2. To rotate, make key `N+2` (variable and environment secret), then set
   `WARREN_RELEASE_SIGNING_INDEX=N+1` and `WARREN_RELEASE_TRUSTED_INDEXES=N+1,N+2`. Binaries of
   the previous release trust `N+1` and verify this one.
3. Once no installs older than that release matter, delete the secret
   `WARREN_RELEASE_PRIVATE_KEY_N`. Its variable may stay for reference.

There is no revocation list for release keys yet: a key that may have leaked is retired by rotating
twice in quick succession, so that releases no longer list it. A node keeps trusting the keys built
into the binary it runs (`--trust-key` and `trust.keys` only add keys), so it stops trusting the
old key once it runs a release without it.

### Keyless signatures

The release workflow also signs `checksums.txt` keyless with cosign (the workflow's GitHub OIDC
identity) and attests the build provenance of every file. These are evidence for people verifying
a release by hand (see below). Warren itself does not check them: it decides trust by the minisign
signatures alone. Keyless signing as a trust root inside Warren, replacing or alongside the
numbered keys, is not done.

## Repository settings

Set these once:

- a tag ruleset for `refs/tags/v*` so only maintainers can create, update or delete release tags, and
  the same rules for `refs/tags/sdk/go/v*`, which are the tags of the SDK module;
- the environment `release` with a required reviewer and deployment tags `v*` only, holding the
  private key secrets;
- the repository variables of the table above.

The default `GITHUB_TOKEN` permission can stay read-only, since every job asks for what it needs.
The workflow runs only on pushed tags: pull requests never reach the release jobs or the
environment's secrets.

## Cutting a release

1. Make sure `main` is green.
2. Set `Release` in `sdk/go/version/version.go` to the new version's `X.Y.Z`, never with a pre-release.
   The release build stamps `channel=release` and, from the tag, the pre-release (`prerelease=rc.1`
   for `v0.1.0-rc.1`), so the binaries report the tag without its `v`. Any other build reports
   `X.Y.Z-dev.<commit time as YYYYMMDDHHMMSS>.g<hash7>` (`.dirty` before the hash for a modified tree), which sorts below every candidate and the release. The workflow fails the
   release when the stamped version differs from the tag without its `v`.
3. In `CHANGELOG.md`, rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD`, add a new empty
   `## [Unreleased]` above it, and add or update the version links at the bottom. The release
   fails when the version has no section; check with `go run ./scripts/changelog vX.Y.Z`.
4. Run `go run ./scripts/modules release-prep X.Y.Z[-rc.N]`, which sets `require
   github.com/warren-mesh/warren-mesh/sdk/go vX.Y.Z` in every module (the replace directives stay,
   so the repository still builds against its own SDK). Put changes to the SDK in an `### SDK`
   subsection of the version's CHANGELOG section, and replace every `vNEXT` in the CHANGELOG with
   `vX.Y.Z` (`grep -n vNEXT CHANGELOG.md`).
5. Commit and get it onto `main`, then tag the commit twice, the release and the SDK module, and push
   both atomically (the SDK tag goes only to the organization repository, where the module path
   resolves):

   ```bash
   git tag -s vX.Y.Z -m vX.Y.Z
   git tag -s sdk/go/vX.Y.Z -m "Warren Go SDK vX.Y.Z"
   git push --atomic upstream main vX.Y.Z sdk/go/vX.Y.Z
   ```

   `release.yml` runs on `vX.Y.Z` only; its `tags: ["v*"]` does not match `sdk/go/v...`. Its
   `release` job runs `go run ./scripts/modules release-check`, and its `sdk-tag` job proves
   after the release that every module builds without the replace against the SDK as tagged.

6. Approve the `sign` job when it asks. When the workflow is green, open the draft release, read
   it, and publish it.
7. On `main`, set `Release` to the next patch version, so builds after the tag are development builds
   of the next release and cannot be mistaken for the tag.

Until a release is published, a development build of it looks up named presets (`linux-exec` and
so on) in that release's assets, which do not exist yet; the error says so. Use `WARREN_PRESET_DIR`
or pass a preset file to test before publishing.

A tag with a `-` suffix (`v0.2.0-rc.1`) makes a prerelease. Tags must follow Semantic Versioning
without build metadata; the workflow refuses anything else.

A failed release can be retried by rerunning the workflow: goreleaser reuses the existing draft and
replaces its assets, and the signing job replaces the presets and bundles. Once a release is
published, do not rerun it or move the tag: fix what was wrong and release the next patch version.
Once the SDK tag was pushed, never re-cut the release on a different commit under the same number
(see the permanence note below).

### Permanence of the SDK tags

Once the organization repository is public, the first fetch of `sdk/go/vX.Y.Z` through
proxy.golang.org freezes it, and sum.golang.org records its hash forever. Therefore an SDK tag is
never moved or deleted. Rerunning the workflow on the same, unmoved tags is fine; what is never done
is re-cutting a release on a different commit under the same number once its SDK tag was pushed: a
fix takes the next patch version. Every `-rc.N` tag also creates a permanent `sdk/go/v...-rc.N`. A bad
SDK version is marked with a `retract` line in `sdk/go/go.mod` in the next release. The module path
`github.com/warren-mesh/warren-mesh/sdk/go` is permanent from the first tag.

Warren and the SDK are released in lockstep: `vX.Y.Z` and `sdk/go/vX.Y.Z` are tagged on the same
commit, every release. Plugin modules are not tagged; they are released as binaries.

## Dry run

[scripts/release/dryrun](scripts/release/dryrun) (`go run ./scripts/release/dryrun`) runs the same pipeline locally with
throwaway keys and needs only goreleaser (v2). It builds the key list from fake variables
(key 1 signs, 1 and 2 are trusted), builds a goreleaser snapshot with the keys built in, signs the
presets and bundles with `scripts/release/sign`, verifies them with the built `warren`, and
checks that a third, untrusted key fails. It never reads or makes a real key. With
`WARREN_DRY_RUN_OUT=<dir>` it keeps the signed files, the binaries and the public half of the
signing key (`trust.pub`) there, for trying `warren node install --bundle ... --trust-key` with them.

For local work beyond the dry run, a long-lived key of your own, made with `warren preset keygen`
and trusted through `--trust-key` or `trust.keys`, saves making a new one each time.

## Verifying a release

Warren verifies presets and bundles itself. By hand, with the release's `warren`:

```bash
warren preset keys                       # the keys this binary trusts
warren preset verify --name linux-systemd --platform linux/amd64 --version X.Y.Z \
  linux-systemd-linux-amd64.yaml         # the .minisig must be beside it
warren bundle verify --platform linux/amd64 --version X.Y.Z warren-X.Y.Z-linux-amd64.tar.gz
```

Add `--trust-key <key>` to trust another key, for example one from the repository variables.

The checksums, with [cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3.1 or
newer. The signature names the release workflow on a version tag of this repository:

```bash
VERSION=X.Y.Z
IDENTITY='^https://github\.com/warren-mesh/warren-mesh/\.github/workflows/release\.yml@refs/tags/v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'
OIDC=https://token.actions.githubusercontent.com

cosign verify-blob checksums.txt --bundle checksums.txt.sigstore.json \
  --certificate-identity-regexp "$IDENTITY" --certificate-oidc-issuer "$OIDC"
sha256sum --ignore-missing -c checksums.txt
```

To accept only one release, replace the regular expression with that tag's exact identity:
`--certificate-identity "https://github.com/warren-mesh/warren-mesh/.github/workflows/release.yml@refs/tags/v$VERSION"`.

The build provenance, with the GitHub CLI:

```bash
gh attestation verify "warren-linux-amd64" --repo warren-mesh/warren-mesh
gh attestation verify "warren-${VERSION}-linux-amd64.tar.gz" --repo warren-mesh/warren-mesh
```
