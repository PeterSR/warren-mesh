package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func TestSwitchRecoversPartialInstall(t *testing.T) {
	state := tmp(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	oldBinary, err := binaryAt(exe)
	if err != nil {
		t.Fatal(err)
	}
	newPath := filepath.Join(state, "new-supervisor")
	if err := os.WriteFile(newPath, []byte("candidate"), 0700); err != nil {
		t.Fatal(err)
	}
	newBinary, err := binaryAt(newPath)
	if err != nil {
		t.Fatal(err)
	}
	old := supervisor.Seed{Mesh: "alpha", StateDir: state, RuntimeDir: filepath.Join(state, "r"), Token: supervisor.Nonce(),
		Supervisor: oldBinary, Warren: supervisor.Warren{Current: oldBinary, Launch: supervisor.Nonce()}}
	if err := supervisor.WriteSeed(old); err != nil {
		t.Fatal(err)
	}
	opt := InstallOptions{Mesh: old.Mesh, StateDir: state, RuntimeDir: old.RuntimeDir, Supervisor: newPath, Warren: exe}
	record := filepath.Join(state, "supervisor-switch.json")
	wantPhase := func(phase string) {
		t.Helper()
		raw, err := os.ReadFile(record)
		if err != nil || !containsPhase(raw, phase) {
			t.Fatalf("want switch phase %s: %s %v", phase, raw, err)
		}
	}
	var calls []string
	crashAt := "old uninstall"
	var cancel context.CancelFunc
	fail := errors.New("fake candidate failed")
	driver := switchDriver{
		call: func(_ context.Context, s supervisor.Seed, verb, input string, print bool) error {
			name := "old"
			if s.Supervisor == newBinary {
				name = "new"
			}
			if print {
				return nil
			}
			calls = append(calls, verb+" "+name)
			if verb == "uninstall" && name == "old" && crashAt == "old uninstall" {
				wantPhase("uninstall-old")
				cancel()
				return context.Canceled
			}
			if verb == "install" {
				given, err := supervisor.ReadSeed(input)
				if err != nil {
					return err
				}
				if err := supervisor.WriteSeed(given); err != nil {
					return err
				}
				if name == "new" && crashAt == "partial candidate" {
					wantPhase("install-candidate")
					cancel()
					return context.Canceled
				}
				if name == "new" && crashAt == "candidate failure" {
					return fail
				}
			}
			return nil
		},
		health: func(_ context.Context, s supervisor.Seed) error {
			if s.Supervisor == oldBinary {
				wantPhase("restore-old")
			} else {
				wantPhase("install-candidate")
			}
			live, err := supervisor.ReadSeed(supervisor.SeedPath(state))
			if err != nil || live.Token != s.Token {
				t.Fatalf("bad health seed: %+v %v", live, err)
			}
			return nil
		},
	}
	ctx, c := context.WithCancel(context.Background())
	cancel = c
	if err := installSupervisor(ctx, opt, driver); !errors.Is(err, context.Canceled) {
		t.Fatalf("uninstall crash: %v", err)
	}
	wantPhase("uninstall-old")
	crashAt = "partial candidate"
	ctx, c = context.WithCancel(context.Background())
	cancel = c
	opt.Supervisor = "" // resumable from the durable switch record alone
	if err := installSupervisor(ctx, opt, driver); !errors.Is(err, context.Canceled) {
		t.Fatalf("partial install crash: %v", err)
	}
	wantPhase("install-candidate")
	crashAt = "candidate failure"
	if err := installSupervisor(context.Background(), opt, driver); !errors.Is(err, fail) {
		t.Fatalf("candidate failure: %v", err)
	}
	if want := []string{"uninstall old", "uninstall old", "install new", "install new", "uninstall new", "install old"}; !reflect.DeepEqual(calls, want) {
		t.Fatalf("switch actions %v, want %v", calls, want)
	}
	if _, err := os.Stat(record); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("switch record remains: %v", err)
	}
	restored, err := supervisor.ReadSeed(supervisor.SeedPath(state))
	if err != nil || restored.Supervisor != old.Supervisor || restored.Token != old.Token || restored.Warren != old.Warren {
		t.Fatalf("old seed not restored: %+v %v", restored, err)
	}
}

func containsPhase(raw []byte, phase string) bool {
	var rec switchRecord
	return json.Unmarshal(raw, &rec) == nil && rec.Phase == phase
}

// switchFixture builds a switch whose candidate passes the dry probe but can
// neither install nor uninstall itself.
func switchFixture(t *testing.T) (state string, opt InstallOptions, old supervisor.Seed, newBinary supervisor.Binary) {
	t.Helper()
	state = tmp(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	oldBinary, err := binaryAt(exe)
	if err != nil {
		t.Fatal(err)
	}
	newPath := filepath.Join(state, "new-supervisor")
	if err := os.WriteFile(newPath, []byte("candidate"), 0700); err != nil {
		t.Fatal(err)
	}
	newBinary, err = binaryAt(newPath)
	if err != nil {
		t.Fatal(err)
	}
	old = supervisor.Seed{Mesh: "alpha", StateDir: state, RuntimeDir: filepath.Join(state, "r"), Token: supervisor.Nonce(),
		Supervisor: oldBinary, Warren: supervisor.Warren{Current: oldBinary, Launch: supervisor.Nonce()}}
	if err := supervisor.WriteSeed(old); err != nil {
		t.Fatal(err)
	}
	opt = InstallOptions{Mesh: old.Mesh, StateDir: state, RuntimeDir: old.RuntimeDir, Supervisor: newPath, Warren: exe}
	return
}

func TestSwitchRestoresOldOnUninstallFailure(t *testing.T) {
	state, opt, old, newBinary := switchFixture(t)
	broken := errors.New("candidate cannot run")
	var calls []string
	driver := switchDriver{
		call: func(_ context.Context, s supervisor.Seed, verb, input string, print bool) error {
			name := "old"
			if s.Supervisor == newBinary {
				name = "new"
			}
			if print {
				return nil
			}
			calls = append(calls, verb+" "+name)
			if name == "new" {
				return broken
			}
			if verb == "install" {
				given, err := supervisor.ReadSeed(input)
				if err != nil {
					return err
				}
				return supervisor.WriteSeed(given)
			}
			return nil
		},
		health: func(context.Context, supervisor.Seed) error { return nil },
	}
	err := installSupervisor(context.Background(), opt, driver)
	if !errors.Is(err, broken) {
		t.Fatalf("want the candidate failure reported, got %v", err)
	}
	if want := []string{"uninstall old", "install new", "uninstall new", "install old"}; !reflect.DeepEqual(calls, want) {
		t.Fatalf("switch actions %v, want %v", calls, want)
	}
	restored, err := supervisor.ReadSeed(supervisor.SeedPath(state))
	if err != nil || restored.Supervisor != old.Supervisor || restored.Token != old.Token {
		t.Fatalf("old seed not restored: %+v %v", restored, err)
	}
	if _, err := os.Stat(filepath.Join(state, "supervisor-switch.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("switch record remains: %v", err)
	}
}

func TestSwitchProbesCandidateBeforeTouchingOld(t *testing.T) {
	state, opt, old, newBinary := switchFixture(t)
	broken := errors.New("candidate cannot run")
	driver := switchDriver{
		call: func(_ context.Context, s supervisor.Seed, verb, input string, print bool) error {
			if s.Supervisor != newBinary || !print {
				t.Errorf("%s ran on the old supervisor before the candidate was proven", verb)
				return nil
			}
			return broken
		},
		health: func(context.Context, supervisor.Seed) error { return nil },
	}
	if err := installSupervisor(context.Background(), opt, driver); !errors.Is(err, broken) {
		t.Fatalf("got %v", err)
	}
	live, err := supervisor.ReadSeed(supervisor.SeedPath(state))
	if err != nil || live.Token != old.Token {
		t.Fatalf("old seed changed: %+v %v", live, err)
	}
	if _, err := os.Stat(filepath.Join(state, "supervisor-switch.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("switch record remains: %v", err)
	}
}
