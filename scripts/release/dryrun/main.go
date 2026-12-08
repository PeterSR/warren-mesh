// Command dryrun runs the release pipeline locally with throwaway keys:
// nothing is published and no real key is read or made.
//
//	go run ./scripts/release/dryrun
//
// It needs goreleaser (v2). In order, as the workflow does it:
//
//  1. makes three throwaway minisign keys in a temporary directory: 1 signs,
//     1 and 2 are trusted (rotation: the next key ships before it signs),
//     3 is not trusted;
//  2. runs the tests of the release scripts, builds WARREN_RELEASE_KEYS the way
//     scripts/release/keys does from fake repository variables, and checks
//     that a signing index outside the trusted ones is refused;
//  3. builds the release with goreleaser --snapshot (no signing, no SBOMs,
//     no publishing) and checks that warren has exactly keys 1 and 2 built
//     in. Snapshot builds report a development version (X.Y.Z-dev...), never
//     the release's;
//  4. signs the presets and bundles with key 1 (scripts/release/sign), which
//     verifies each with the built warren and no --trust-key;
//  5. checks that signing with key 3 fails that verification.
//
// The keys are removed at the end; the build stays in dist/. With
// WARREN_DRY_RUN_OUT set to a directory, the signed presets and bundles, the
// binaries and the public half of key 1 (trust.pub) are copied there, for
// trying `warren node install` with them. GORELEASER names another goreleaser
// binary.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/scripts/release/internal/release"
)

func main() {
	if err := run(os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(stdout, stderr io.Writer) error {
	root, err := moduleRoot()
	if err != nil {
		return err
	}
	if err := os.Chdir(root); err != nil {
		return err
	}
	var gv bytes.Buffer
	if err := command(&gv, stderr, nil, "go", "env", "GOVERSION"); err != nil {
		return err
	}
	if err := checkReleaseGo(modules.Repo, strings.TrimSpace(gv.String())); err != nil {
		return err
	}
	goreleaser := os.Getenv("GORELEASER")
	if goreleaser == "" {
		goreleaser = "goreleaser"
	}
	tmp, err := os.MkdirTemp("", "warren-dry-run-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	fmt.Fprintln(stdout, "== throwaway keys")
	keygen := filepath.Join(tmp, "keygen")
	if err := command(nil, stderr, nil, "go", "build", "-o", keygen, "./cmd/warren"); err != nil {
		return err
	}
	pubs := map[int]string{}
	for n := 1; n <= 3; n++ {
		var out bytes.Buffer
		if err := command(&out, stderr, nil, keygen, "preset", "keygen", "--out", filepath.Join(tmp, fmt.Sprintf("key%d", n))); err != nil {
			return err
		}
		pub, ok := publicKeyLine(out.String())
		if !ok {
			return fmt.Errorf("warren preset keygen printed no public key:\n%s", out.String())
		}
		pubs[n] = pub
		if err := os.WriteFile(filepath.Join(tmp, fmt.Sprintf("key%d.pub", n)), []byte(pub+"\n"), 0o600); err != nil {
			return err
		}
	}
	varsJSON, err := json.Marshal(map[string]string{
		"WARREN_RELEASE_TRUSTED_INDEXES": "1,2",
		"WARREN_RELEASE_SIGNING_INDEX":   "1",
		"WARREN_RELEASE_PUBLIC_KEY_1":    pubs[1],
		"WARREN_RELEASE_PUBLIC_KEY_2":    pubs[2],
		"WARREN_RELEASE_PUBLIC_KEY_3":    pubs[3],
	})
	if err != nil {
		return err
	}

	fmt.Fprintln(stdout, "== trusted keys")
	if err := command(stdout, stderr, nil, "go", "test", "-short", "-count=1", "./scripts/release/..."); err != nil {
		return err
	}
	one, three := "1", "3"
	keys, err := release.TrustedKeys(string(varsJSON), &one)
	if err != nil {
		return err
	}
	if _, err := release.TrustedKeys(string(varsJSON), &three); err == nil {
		return errors.New("keys accepted a signing key the release does not trust")
	}

	fmt.Fprintln(stdout, "== goreleaser snapshot")
	var glog bytes.Buffer
	env := append(os.Environ(), "GOWORK=off", "WARREN_RELEASE_KEYS="+strings.Join(keys, ","))
	if err := command(&glog, &glog, env, goreleaser, "release", "--snapshot", "--clean", "--skip=sign,sbom"); err != nil {
		stderr.Write(glog.Bytes())
		return err
	}
	bins := filepath.Join(tmp, "bins")
	if err := os.MkdirAll(bins, 0o777); err != nil {
		return err
	}
	// The binary "archives" are the release assets, named as the presets
	// expect; copy them under those names, as the signing job downloads them.
	artifacts, err := os.ReadFile(filepath.Join("dist", "artifacts.json"))
	if err != nil {
		return err
	}
	assets, err := releaseBinaries(artifacts)
	if err != nil {
		return err
	}
	for _, a := range assets {
		if err := copyFile(a.Path, filepath.Join(bins, a.Name)); err != nil {
			return err
		}
	}
	// Every asset checksums.txt lists is there and matches, as the signing
	// job checks it.
	sums, err := os.ReadFile(filepath.Join("dist", "checksums.txt"))
	if err != nil {
		return err
	}
	if err := verifyChecksums(bins, sums); err != nil {
		return err
	}
	warren := filepath.Join(bins, "warren-"+runtime.GOOS+"-"+runtime.GOARCH)
	if fi, err := os.Stat(warren); err != nil || fi.Mode()&0o111 == 0 {
		return fmt.Errorf("%s is not an executable file: %v", warren, err)
	}
	var versionOut bytes.Buffer
	if err := command(&versionOut, stderr, nil, warren, "version"); err != nil {
		return err
	}
	version := strings.TrimRight(versionOut.String(), "\n")
	// warren trusts exactly keys 1 and 2, as the release job checks.
	if err := release.CheckWarren(warren, keys); err != nil {
		return err
	}
	// A build without the keys (the one that made them) fails that check.
	if release.CheckWarren(keygen, keys) == nil {
		return errors.New("keys --check accepted a warren without the release keys")
	}

	fmt.Fprintln(stdout, "== sign with key 1")
	outDir := filepath.Join(tmp, "out")
	err = release.Sign(release.SignOptions{
		Warren: warren, Binaries: bins, Version: version, KeyFile: filepath.Join(tmp, "key1"), Out: outDir,
		Stdout: stdout, Stderr: stderr,
	})
	if err != nil {
		return err
	}
	signed, err := listFiles(outDir)
	if err != nil {
		return err
	}
	for _, f := range signed {
		fmt.Fprintf(stdout, "  %s\n", f)
	}
	sumsOut, err := checksumFile(outDir, signed)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(outDir, "SHA256SUMS"), sumsOut, 0o644); err != nil {
		return err
	}

	fmt.Fprintln(stdout, "== an untrusted key fails")
	err = release.Sign(release.SignOptions{
		Warren: warren, Binaries: bins, Version: version, KeyFile: filepath.Join(tmp, "key3"), Out: filepath.Join(tmp, "out3"),
		Stdout: io.Discard, Stderr: io.Discard,
	})
	if err == nil {
		return errors.New("a preset signed by an untrusted key verified")
	}
	if dst := os.Getenv("WARREN_DRY_RUN_OUT"); dst != "" {
		if err := os.MkdirAll(dst, 0o777); err != nil {
			return err
		}
		for _, dir := range []string{outDir, bins} {
			names, err := listFiles(dir)
			if err != nil {
				return err
			}
			for _, name := range names {
				if err := copyFile(filepath.Join(dir, name), filepath.Join(dst, name)); err != nil {
					return err
				}
			}
		}
		if err := copyFile(filepath.Join(tmp, "key1.pub"), filepath.Join(dst, "trust.pub")); err != nil {
			return err
		}
	}
	count := 0
	for _, f := range signed {
		if strings.HasSuffix(f, ".minisig") {
			count++
		}
	}
	fmt.Fprintf(stdout, "dry run passed: %d signatures for %s\n", count, version)
	return nil
}

// moduleRoot is the directory of the module this program is run in.
// checkReleaseGo refuses a Go other than modules.ReleaseGo when a released
// binary is built on the release Go only, so a dry run, and anything built
// from it, never links gVisor against a runtime its gate did not check.
func checkReleaseGo(r modules.Registry, goVersion string) error {
	if goVersion == "go"+modules.ReleaseGo {
		return nil
	}
	for _, b := range r.Released() {
		if b.GoToolchain == modules.ToolchainRelease {
			return fmt.Errorf("%s is built on go%s only and this is %s: run the dry run with that Go (GOTOOLCHAIN=go%s)", b.Name, modules.ReleaseGo, goVersion, modules.ReleaseGo)
		}
	}
	return nil
}

func moduleRoot() (string, error) {
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		return "", err
	}
	mod := strings.TrimSpace(string(out))
	if mod == "" || mod == os.DevNull {
		return "", errors.New("run it inside the warren-mesh module")
	}
	return filepath.Dir(mod), nil
}

// command runs a program with the given stdout and stderr (nil discards) and
// environment (nil inherits).
func command(stdout, stderr io.Writer, env []string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr, cmd.Env = stdout, stderr, env
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}

// publicKeyLine finds the "public key: " line of `warren preset keygen`.
func publicKeyLine(out string) (string, bool) {
	for _, l := range strings.Split(out, "\n") {
		if pub, ok := strings.CutPrefix(l, "public key: "); ok {
			return pub, true
		}
	}
	return "", false
}

type asset struct{ Path, Name string }

var releaseBinaryRe = regexp.MustCompile(`-(linux|darwin|windows)-(amd64|arm64)(\.exe)?$`)

// releaseBinaries picks the binaries named <binary>-<os>-<arch>[.exe] from
// goreleaser's dist/artifacts.json.
func releaseBinaries(artifactsJSON []byte) ([]asset, error) {
	var all []struct {
		Name string `json:"name"`
		Path string `json:"path"`
		Type string `json:"type"`
	}
	if err := json.Unmarshal(artifactsJSON, &all); err != nil {
		return nil, fmt.Errorf("artifacts.json: %w", err)
	}
	var out []asset
	for _, a := range all {
		if a.Type == "Binary" && releaseBinaryRe.MatchString(a.Name) {
			out = append(out, asset{Path: a.Path, Name: a.Name})
		}
	}
	return out, nil
}

// verifyChecksums checks the files of dir against a checksums.txt text, like
// `sha256sum -c --strict`: every line must be well formed, and every file it
// names must be there and match.
func verifyChecksums(dir string, checksums []byte) error {
	sc := bufio.NewScanner(bytes.NewReader(checksums))
	n := 0
	for sc.Scan() {
		line := sc.Text()
		sum, name, ok := strings.Cut(line, "  ")
		if !ok || len(sum) != sha256.Size*2 || name == "" {
			return fmt.Errorf("checksums.txt: improperly formatted line %q", line)
		}
		if _, err := hex.DecodeString(sum); err != nil {
			return fmt.Errorf("checksums.txt: improperly formatted line %q", line)
		}
		got, err := fileSum(filepath.Join(dir, name))
		if err != nil {
			return fmt.Errorf("checksums.txt: %s: %w", name, err)
		}
		if !strings.EqualFold(got, sum) {
			return fmt.Errorf("checksums.txt: %s: checksum did not match", name)
		}
		n++
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if n == 0 {
		return errors.New("checksums.txt lists no files")
	}
	return nil
}

func fileSum(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// checksumFile is `sha256sum -- *` of the named files of dir.
func checksumFile(dir string, names []string) ([]byte, error) {
	var b bytes.Buffer
	for _, name := range names {
		sum, err := fileSum(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(&b, "%s  %s\n", sum, name)
	}
	return b.Bytes(), nil
}

// listFiles returns the sorted names of the regular files in dir.
func listFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	return names, nil
}

// copyFile copies a file with its permission bits.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fi.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
