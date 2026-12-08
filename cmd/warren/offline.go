package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

// Commands that need no running node: building bundles, the artifact store
// and presets.

type offlineFlags struct {
	out, key, artifacts string
	trust               []string
	want                bundle.Want
	// store is the shared binary store as the selected mesh uses it (a
	// store with no mesh when none is selected).
	store *artifact.Store
}

// libDir is the artifact store: WARREN_LIB_DIR, else the platform default.
func libDir() string {
	if v := os.Getenv("WARREN_LIB_DIR"); v != "" {
		return v
	}
	dirs, err := platform.DefaultDirs()
	if err != nil {
		die(err)
	}
	return dirs.Lib
}

// offlineStore is the artifact store for the commands that need no running
// node. What they add is claimed for the mesh chosen by --mesh, WARREN_MESH or
// the only mesh here; with several meshes and none chosen nothing can be
// claimed, and the file is protected only by the store's one hour minimum age.
func offlineStore(meshFlag, stateBase string) (*artifact.Store, string, error) {
	s := &artifact.Store{Dir: libDir()}
	mesh := meshFlag
	if mesh == "" {
		mesh = os.Getenv("WARREN_MESH")
	}
	if mesh == "" {
		switch here := meshesHere(stateBase); len(here) {
		case 0:
			return s, "", nil
		case 1:
			mesh = here[0]
		default:
			return s, "note: several meshes here and none chosen (--mesh or WARREN_MESH): the file is claimed by no mesh and is protected from collection only for its first hour", nil
		}
	}
	if !object.ValidLocalMeshName(mesh) {
		return nil, "", fmt.Errorf("mesh name %q is not valid", mesh)
	}
	s.Mesh, s.State = mesh, filepath.Join(stateBase, mesh)
	return s, "", nil
}

// buildBundle packs dir into an archive, stores it, re-reads it and signs it
// when a key was given. A signed preset in dir is verified against the
// release keys and the --trust-key keys of this command, nothing else.
func buildBundle(f offlineFlags, dir string) (out, hash string, b *bundle.Bundle, err error) {
	files, err := bundle.ReadDir(dir)
	if err != nil {
		return "", "", nil, err
	}
	if err := bundle.CheckProgramScripts(files); err != nil {
		return "", "", nil, err
	}
	var buf bytes.Buffer
	if err := bundle.Write(&buf, files); err != nil {
		return "", "", nil, err
	}
	out = f.out
	if out == "" {
		out = filepath.Base(filepath.Clean(dir)) + ".tar.gz"
	}
	trust, err := bundle.NewTrust(true, f.trust...)
	if err != nil {
		return "", "", nil, err
	}
	// Verify and sign a temporary copy first: a bundle that is refused, or
	// signed with a bad key, is neither left at out nor stored.
	sum := sha256.Sum256(buf.Bytes())
	tf, err := os.CreateTemp(filepath.Dir(out), filepath.Base(out)+".partial-*")
	if err != nil {
		return "", "", nil, err
	}
	tmp := tf.Name()
	defer os.Remove(tmp) // gone after the rename
	_, werr := tf.Write(buf.Bytes())
	if cerr := tf.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		return "", "", nil, werr
	}
	if err := os.Chmod(tmp, 0o644); err != nil {
		return "", "", nil, err
	}
	b, err = bundle.Read(tmp, bundle.Options{SHA256: hex.EncodeToString(sum[:]), Trust: trust})
	if err != nil {
		return "", "", nil, err
	}
	var sig []byte
	if f.key != "" {
		priv, err := os.ReadFile(f.key)
		if err != nil {
			return "", "", nil, err
		}
		if sig, err = bundle.SignArchive(tmp, priv); err != nil {
			return "", "", nil, err
		}
	}
	// Everything that can fail on the disk is written before anything is
	// replaced, so the window below holds only renames. An archive is never
	// paired with an older signature: the previous one is removed first.
	sigTmp := tmp + ".minisig"
	if sig != nil {
		defer os.Remove(sigTmp)
		if err := os.WriteFile(sigTmp, sig, 0o644); err != nil {
			return "", "", nil, err
		}
	}
	if err := os.Remove(out + ".minisig"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", "", nil, err
	}
	if err := os.Rename(tmp, out); err != nil {
		return "", "", nil, err
	}
	if sig != nil {
		if err := os.Rename(sigTmp, out+".minisig"); err != nil {
			return "", "", nil, err
		}
	}
	hash, _, err = f.store.PutFile(out)
	if err != nil {
		return "", "", nil, err
	}
	return out, hash, b, nil
}

func offline(cmd string, pos []string, f offlineFlags) bool {
	switch cmd {
	case "bundle":
		if len(pos) != 1 {
			die(fmt.Errorf("bundle needs the directory"))
		}
		out, h, b, err := buildBundle(f, pos[0])
		if err != nil {
			die(err)
		}
		outf("%s sha256:%s (%s %s, %d objects)\n", out, h, b.Manifest.Header.Name, b.Manifest.Header.Version, len(b.Manifest.Objects))
	case "artifact add":
		if len(pos) != 1 {
			die(fmt.Errorf("artifact add needs the file"))
		}
		h, p, err := f.store.PutFile(pos[0])
		if err != nil {
			die(err)
		}
		outf("sha256:%s %s\n", h, p)
	case "preset keygen":
		if f.out == "" {
			die(fmt.Errorf("preset keygen needs --out <file> for the private key"))
		}
		// Never replace a key: an existing file may be the only copy of a
		// release key.
		for _, p := range []string{f.out, f.out + ".pub"} {
			if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
				die(fmt.Errorf("preset keygen: %s exists; remove it or choose another --out", p))
			}
		}
		pub, priv, err := bundle.GenerateKey()
		if err != nil {
			die(err)
		}
		k, _ := bundle.ParseTrustKey(pub)
		if err := writeKeypair(f.out, k.String(), priv); err != nil {
			die(err)
		}
		outf("public key: %s\ntrust key:  %s (also in %s.pub)\n", pub, k, f.out)
	case "preset build":
		if len(pos) == 0 && f.want.Name != "" && f.want.Platform != "" && f.artifacts != "" && f.key != "" {
			v := f.want.Version
			if v == "" {
				v = version.Version
			}
			yaml, err := preset.Build(f.want.Name, f.want.Platform, v, f.artifacts)
			if err != nil {
				die(err)
			}
			path := f.out
			if path == "" {
				path = preset.Filename(f.want.Name, f.want.Platform)
			}
			if err := os.WriteFile(path, yaml, 0644); err != nil {
				die(err)
			}
			pos = []string{path}
		}
		if len(pos) != 1 || f.key == "" {
			die(fmt.Errorf("preset build needs --key <file> and the preset's warren.yaml"))
		}
		priv, err := os.ReadFile(f.key)
		if err != nil {
			die(err)
		}
		msg, err := os.ReadFile(pos[0])
		if err != nil {
			die(err)
		}
		m, err := bundle.ParseManifest(map[string][]byte{bundle.ManifestName: msg})
		if err != nil {
			die(err)
		}
		sig, err := bundle.Sign(priv, msg, fmt.Sprintf("warren preset %s %s", m.Header.Name, m.Header.Version))
		if err != nil {
			die(err)
		}
		if err := os.WriteFile(pos[0]+".minisig", sig, 0o644); err != nil {
			die(err)
		}
		outln(pos[0] + ".minisig")
	case "preset keys":
		if len(pos) != 0 {
			die(fmt.Errorf("preset keys takes no arguments"))
		}
		for _, k := range bundle.ReleaseKeys() {
			tk, err := bundle.ParseTrustKey(k)
			if err != nil {
				die(fmt.Errorf("built-in release key %q: %w", k, err))
			}
			outln(tk)
		}
	case "bundle verify":
		if len(pos) != 1 {
			die(fmt.Errorf("bundle verify needs the archive"))
		}
		sig, err := os.ReadFile(pos[0] + ".minisig")
		if err != nil {
			die(err)
		}
		trust, err := bundle.NewTrust(true, f.trust...)
		if err != nil {
			die(err)
		}
		h, err := bundle.VerifyArchive(pos[0], sig, trust)
		if err != nil {
			die(err)
		}
		b, err := bundle.Read(pos[0], bundle.Options{SHA256: h, Want: f.want, Trust: trust})
		if err != nil {
			die(err)
		}
		hd := b.Manifest.Header
		outf("%s %s sha256:%s (%s, %d objects)\n", hd.Name, hd.Version, h, strings.TrimSpace(hd.Platform+" "+strings.Join(hd.Platforms, " ")), len(b.Manifest.Objects))
	case "preset verify":
		if len(pos) != 1 {
			die(fmt.Errorf("preset verify needs the preset's warren.yaml"))
		}
		msg, err := os.ReadFile(pos[0])
		if err != nil {
			die(err)
		}
		sig, err := os.ReadFile(pos[0] + ".minisig")
		if err != nil {
			die(err)
		}
		trust, err := bundle.NewTrust(true, f.trust...)
		if err != nil {
			die(err)
		}
		m, signer, err := bundle.VerifyPreset(msg, sig, trust, f.want)
		if err != nil {
			die(err)
		}
		outf("%s %s signed by %s\n", m.Header.Name, m.Header.Version, signer)
	default:
		return false
	}
	return true
}

// writeKeypair writes the private key to out and the trust key next to it,
// in the form --trust-key and a trust.keys file take, so it is not lost with
// the terminal output. The trust key goes first and exclusively: if something
// took the name since the caller looked, the call fails before a private key
// exists, so a private key is never left without its trust key. The private
// key comes second, and a failure there takes the file this call made back
// out. Neither file is ever replaced.
func writeKeypair(out, trust string, priv []byte) error {
	if err := fsutil.WriteExclusive(out+".pub", 0o644, func(w io.Writer) error { _, err := io.WriteString(w, trust+"\n"); return err }); err != nil {
		return err
	}
	if err := fsutil.WriteExclusive(out, 0o600, func(w io.Writer) error { _, err := w.Write(priv); return err }); err != nil {
		_ = os.Remove(out + ".pub")
		return err
	}
	return nil
}
