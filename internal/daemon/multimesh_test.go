//go:build unix

package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Two meshes on one host share one binary store. Mesh "alpha" collects in a
// loop while mesh "beta" takes Distribution versions over the real mesh
// transport and a third mesh installs binaries: nothing any of them was
// handed is ever missing, and what nobody lists is collected.
func TestConcurrentGCAcrossMeshes(t *testing.T) {
	lib := filepath.Join(tmp(t), "lib")
	alpha := meshOfLib(t, map[string]string{"alpha": lib}, "alpha")[0]
	beta := meshOfLib(t, map[string]string{"bapply": lib}, "bcreate", "bapply")
	creator, applier := beta[0], beta[1]
	applier.acceptFrom(t, creator.key())
	for _, n := range beta {
		n.runUpdater(t)
	}

	// Old, unreferenced bytes in the shared store: due for collection.
	var junk []string
	for i := 0; i < 5; i++ {
		body := fmt.Sprintf("junk %d", i)
		sum := sha256.Sum256([]byte(body))
		h := hex.EncodeToString(sum[:])
		p, err := (&artifact.Store{Dir: lib}).Put(h, "junk", strings.NewReader(body), 0)
		if err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-30 * 24 * time.Hour) // testwait:ok clock arithmetic for file age or collection time, not a wait
		os.Chtimes(p, old, old)
		os.Chtimes(filepath.Dir(p), old, old)
		junk = append(junk, h)
	}

	// The binaries the third mesh will install are in the store already,
	// old and listed by nobody: only what the install does to them keeps
	// them from the collection loop.
	toolDir := t.TempDir()
	type tool struct{ src, hex string }
	var tools []tool
	for i := 0; i < 12; i++ {
		body := fmt.Sprintf("#!/bin/sh\nexit %d\n", i)
		src := filepath.Join(toolDir, fmt.Sprintf("tool%d", i))
		if err := os.WriteFile(src, []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(body))
		h := hex.EncodeToString(sum[:])
		p, err := (&artifact.Store{Dir: lib}).Put(h, filepath.Base(src), strings.NewReader(body), 0)
		if err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-30 * 24 * time.Hour) // testwait:ok clock arithmetic for file age or collection time, not a wait
		os.Chtimes(p, old, old)
		os.Chtimes(filepath.Dir(p), old, old)
		tools = append(tools, tool{src, h})
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var collections int
	// The loops end before the test does, also when it fails: the node
	// cleanups close the daemons they use.
	stopLoops := sync.OnceFunc(func() { close(stop); wg.Wait() })
	defer stopLoops()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := alpha.d.GC(); err != nil {
				t.Errorf("alpha gc: %v", err)
				return
			}
			collections++
			time.Sleep(3 * time.Millisecond) // testwait:ok pacing inside a concurrency stress loop, not a wait on a condition
		}
	}()

	// A third mesh installs binaries into the same store meanwhile (the seed
	// binaries of its supervisor), each under its own mesh name.
	wg.Add(1)
	go func() {
		defer wg.Done()
		dir := t.TempDir()
		for i, tl := range tools {
			opt := InstallOptions{Mesh: "gamma", StateDir: dir, LibDir: lib}
			got, err := installBinary(opt, supervisor.Binary{Path: tl.src, SHA256: tl.hex})
			if err != nil {
				t.Errorf("install %d: %v", i, err)
				return
			}
			if err := got.Verify(); err != nil {
				t.Errorf("binary %d missing after install: %v", i, err)
				return
			}
			time.Sleep(5 * time.Millisecond) // testwait:ok pacing inside a concurrency stress loop, not a wait on a condition
		}
	}()

	uid := ""
	for i := 1; i <= 2; i++ {
		version := fmt.Sprintf("1.%d.0", i)
		h := makeBundle(t, "bench", version, []string{fmt.Sprintf("v%d", i)}, creator)
		apply(t, creator.d, distManifest("bench", version, []any{map[string]any{"keys": []string{applier.key()}}}, h))
		if uid == "" {
			uid = creator.distUID(t, "bench")
		}
		digest := creator.distDigest(t, "bench")
		applier.wantDist(t, "bench", uid, digest, "applied")
		testwait.For(t, "applier runs "+version, func() bool {
			v := applier.committedProgram("bench")
			return v != nil && programArgs(v) == fmt.Sprintf("v%d", i)
		})
		applier.wantState("bench", "running")
		// The applied bundle is in the shared store and is not collected
		// while beta lists it, however often alpha collects.
		if _, err := applier.lib().Path(h); err != nil {
			t.Fatalf("bundle %s of an applied version is gone: %v", version, err)
		}
	}
	stopLoops()
	if collections < 3 {
		t.Fatalf("alpha collected only %d times", collections)
	}
	// Alpha's collections removed what nobody lists, and did it for real.
	res, err := alpha.d.GC()
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range junk {
		if alpha.lib().Has(h) {
			t.Fatalf("unreferenced old artifact %s survived (last gc %+v)", h, res)
		}
	}
	// Beta's refs list its applied bundle, and its claims are in the store.
	refs, err := alpha.lib().Referenced()
	if err != nil {
		t.Fatal(err)
	}
	cur := applier.committedProgram("bench")
	if cur == nil || !refs[strings.TrimPrefix(cur.Object.Metadata.Annotations["warren/bundle"], "sha256:")] {
		t.Fatalf("beta's current bundle is not listed in the store: %v", refs)
	}
	if _, err := os.Stat(filepath.Join(lib, "refs", "bapply")); err != nil {
		t.Fatalf("beta wrote no refs file: %v", err)
	}
	_ = context.Background()
}

// An install lists the seed's binaries for its mesh for good: a collection
// long after the claim lapsed, by another mesh, still keeps them.
func TestInstalledSeedBinariesStayListed(t *testing.T) {
	lib := filepath.Join(tmp(t), "lib")
	dir := t.TempDir()
	src := filepath.Join(dir, "warren-x")
	body := "#!/bin/sh\nexit 0\n"
	if err := os.WriteFile(src, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(body))
	h := hex.EncodeToString(sum[:])
	got, err := installBinary(InstallOptions{Mesh: "gamma", StateDir: dir, LibDir: lib}, supervisor.Binary{Path: src, SHA256: h})
	if err != nil {
		t.Fatal(err)
	}
	other := &artifact.Store{Dir: lib, Mesh: "alpha"}
	if res, err := other.GC(time.Now().Add(48*time.Hour), 0); err != nil || len(res.Removed) != 0 { // testwait:ok clock arithmetic for file age or collection time, not a wait
		t.Fatalf("the seed's binary was collected after the claim lapsed: %+v %v", res, err)
	}
	if err := got.Verify(); err != nil {
		t.Fatal(err)
	}
}
