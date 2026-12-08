package selfupdate_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
)

// Warren upgrades through a Distribution from a remote principal: a
// supervised node "beta" (the upgrade test binaries under warren-exec's
// supervisor) and an in-process principal "alpha" granted `*` there.

func controlAt(socket, method, path string, body any) ([]byte, error) {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, Timeout: 20 * time.Second}
	req, _ := http.NewRequest(method, "http://warren/v1/control/"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err = io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return raw, fmt.Errorf("%s: %s", resp.Status, raw)
	}
	return raw, err
}

type corePrincipal struct {
	d      *daemon.Daemon
	cancel context.CancelFunc
	link   *tcplink.Link
	sock   string
}

func (p *corePrincipal) stop() {
	if p.cancel != nil {
		p.cancel()
		p.d.Close()
		p.cancel = nil
	}
}

func linkObjects() map[string]any {
	return map[string]any{"objects": []any{
		map[string]any{"kind": "ExternalProgram", "metadata": map[string]string{"name": "tcp"}, "spec": map[string]any{}},
		map[string]any{"kind": "Link", "metadata": map[string]string{"name": "tcp"}, "spec": map[string]any{"program": "tcp"}},
	}}
}

func coreMesh(t *testing.T, m *localMesh) *corePrincipal {
	t.Helper()
	m.start()
	m.wait("initial handshake", m.health)
	ctl := filepath.Join(m.seed.RuntimeDir, "control.sock")
	if _, err := controlAt(ctl, http.MethodPost, "apply", linkObjects()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	betaLink, err := tcplink.Listen(ctx, filepath.Join(m.seed.RuntimeDir, "programs", "tcp", "link.sock"), "beta", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go betaLink.Run(ctx)

	root, err := os.MkdirTemp("", "coreup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	actx, acancel := context.WithCancel(ctx)
	d, err := daemon.Start(actx, daemon.Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	p := &corePrincipal{d: d, cancel: acancel, sock: filepath.Join(root, "r", "control.sock")}
	t.Cleanup(p.stop)
	if _, err := controlAt(p.sock, http.MethodPost, "apply", linkObjects()); err != nil {
		t.Fatal(err)
	}
	if p.link, err = tcplink.Listen(ctx, filepath.Join(root, "r", "programs", "tcp", "link.sock"), "alpha", "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	go p.link.Run(actx)
	p.link.Client.SetRoutes([]link.Route{{Name: "beta", Address: betaLink.Address()}})
	betaLink.Client.SetRoutes([]link.Route{{Name: "alpha", Address: p.link.Address()}})
	m.wait("alpha's link", func() bool {
		l := d.Node().Links()["tcp"]
		return l != nil && func() bool { _, up := l.Up(); return up }()
	})
	if _, err := controlAt(p.sock, http.MethodPost, "init", map[string]string{"node": "alpha"}); err != nil {
		t.Fatal(err)
	}
	raw, err := controlAt(p.sock, http.MethodPost, "invites", map[string]string{"node": "beta"})
	if err != nil {
		t.Fatal(err)
	}
	var invite struct{ Code string }
	_ = json.Unmarshal(raw, &invite)
	m.wait("beta's link", func() bool {
		raw, err := controlAt(ctl, http.MethodGet, "status", nil)
		return err == nil && bytes.Contains(raw, []byte(`"up":true`))
	})
	if _, err := controlAt(ctl, http.MethodPost, "join", map[string]string{"code": invite.Code}); err != nil {
		t.Fatal(err)
	}
	return p
}

// corePreset builds a signed core preset naming the candidate binary, and
// stores it and the binary in beta's artifact store.
func corePreset(t *testing.T, m *localMesh, priv []byte) string {
	t.Helper()
	plat := runtime.GOOS + "/" + runtime.GOARCH
	manifest := fmt.Sprintf("kind: Bundle\nformat: 1\nname: core\nversion: 99.0.0\nplatform: %s\ncore: warren\nartifacts: [{name: warren, platform: %s, sha256: %s}]\n",
		plat, plat, m.candidate.SHA256)
	sig, err := bundle.Sign(priv, []byte(manifest), "warren preset")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: []byte(manifest)}, {Name: "warren.yaml.minisig", Data: sig}}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	hx := hex.EncodeToString(sum[:])
	dirs, err := platform.DefaultDirs()
	if err != nil {
		t.Fatal(err)
	}
	lib := &artifact.Store{Dir: dirs.Lib}
	if _, err := lib.Put(hx, "bundle.tar.gz", bytes.NewReader(buf.Bytes()), 0); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(m.candidate.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := lib.Put(m.candidate.SHA256, "warren", f, 0); err != nil {
		t.Fatal(err)
	}
	return hx
}

func committedWarren(t *testing.T, ctl string) string {
	raw, err := controlAt(ctl, http.MethodGet, "objects?kind=Program&name=warren", nil)
	if err != nil {
		return ""
	}
	return string(raw)
}

func TestCoreUpgradeFromRemotePrincipal(t *testing.T) {
	for _, fault := range []string{"confirmed", "principal-gone", "before-confirmation", "after-confirmation"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			m := meshForUpgrade(t)
			// The principal may be the dialling side of the session the
			// candidate closes at ready, and then it redials after an
			// ordinary backoff of up to 30 s (see the redial backoff in
			// internal/mesh), well inside the product's 120 s confirm
			// window. A candidate that must confirm (confirmed, and
			// after-confirmation, whose fault follows the confirmation)
			// gets a window that covers that backoff. A short one could
			// fail the attempt first, and after-confirmation's fault would
			// then never be consumed. Only principal-gone tests the confirm
			// deadline, and it alone keeps a short window: the principal
			// is stopped, so the candidate is never confirmed and the
			// deadline fires on time whatever the load. The ready window
			// stays at the wide default for all of them.
			switch fault {
			case "confirmed", "after-confirmation":
				m.confirm = 60 * time.Second
			case "principal-gone":
				m.confirm = 6 * time.Second
			}
			alpha := coreMesh(t, m)
			ctl := filepath.Join(m.seed.RuntimeDir, "control.sock")
			t.Cleanup(func() {
				if t.Failed() {
					raw, _ := controlAt(ctl, http.MethodGet, "objects?kind=Status&node=*", nil)
					t.Logf("beta's Status: %s", raw)
				}
			})
			alphaKey := alpha.d.Node().Self()
			betaKey := ""
			m.wait("beta joined", func() bool {
				raw, err := controlAt(ctl, http.MethodGet, "status", nil)
				var st struct{ Key, State string }
				if err == nil && json.Unmarshal(raw, &st) == nil && st.State == "active" {
					betaKey = st.Key
					return true
				}
				return false
			})
			pub, priv, err := bundle.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			tk, _ := bundle.ParseTrustKey(pub)
			if _, err := controlAt(ctl, http.MethodPost, "apply", map[string]any{"objects": []any{
				map[string]any{"kind": "Node", "metadata": map[string]string{"name": "node"}, "spec": map[string]any{"trust": map[string]any{"keys": []string{tk.String()}}}},
				map[string]any{"kind": "NodePolicy", "metadata": map[string]string{"name": "node"}, "spec": map[string]any{"accept": []any{
					map[string]any{"name": "admin", "kinds": []string{"*"}, "from": map[string]any{"keys": []string{alphaKey}}}}}},
			}}); err != nil {
				t.Fatal(err)
			}
			hx := corePreset(t, m, priv)
			before := m.readSeed().Warren.Launch
			switch fault {
			case "before-confirmation", "after-confirmation":
				m.inject(fault, "exit")
			}
			if _, err := controlAt(alpha.sock, http.MethodPost, "apply", map[string]any{"objects": []any{
				map[string]any{"kind": "Distribution", "metadata": map[string]string{"name": "core"}, "spec": map[string]any{
					"nodes": []any{map[string]any{"keys": []string{betaKey}}}, "version": "99.0.0",
					"bundles": map[string]any{runtime.GOOS + "/" + runtime.GOARCH: map[string]any{"sha256": hx}}}},
			}}); err != nil {
				t.Fatal(err)
			}
			m.wait("the attempt starts", func() bool { a := m.readSeed().Attempt; return a != nil && a.New.SHA256 == m.candidate.SHA256 })
			if fault == "principal-gone" {
				alpha.stop()
			}
			if fault == "confirmed" {
				m.waitUpTo(75*time.Second, "promotion", func() bool {
					s := m.readSeed()
					return s.Warren.Current.SHA256 == m.candidate.SHA256 && s.Attempt == nil && s.Settled == nil && m.health()
				})
				m.wait("the candidate's Program committed", func() bool {
					out := committedWarren(t, ctl)
					return strings.Contains(out, m.readSeed().Warren.Current.Path) && strings.Contains(out, alphaKey)
				})
				return
			}
			if fault == "before-confirmation" || fault == "after-confirmation" {
				m.wait("the fault to be consumed", func() bool {
					_, err := os.Stat(filepath.Join(m.seed.StateDir, ".fault-"+fault))
					return errors.Is(err, os.ErrNotExist)
				})
			}
			m.wait("the old binary back", func() bool {
				s := m.readSeed()
				return s.Warren.Current == m.old && s.Warren.Launch != before && s.Attempt == nil && s.Settled == nil && m.health()
			})
			if out := committedWarren(t, ctl); strings.Contains(out, m.candidate.SHA256) {
				t.Fatalf("the failed candidate's Program stayed: %s", out)
			}
			m.wait("the version is fenced", func() bool {
				raw, err := controlAt(ctl, http.MethodGet, "objects?kind=Status&node=*", nil)
				return err == nil && bytes.Contains(raw, []byte(`"rolled-back"`))
			})
		})
	}
}
