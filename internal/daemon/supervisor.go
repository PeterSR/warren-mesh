package daemon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

type managed struct {
	seed                 supervisor.Seed
	launch               string
	candidate, restoring bool
	client               *supervisor.Client
}

func newManaged(cfg *Config) (*managed, error) {
	if cfg.Seed == nil {
		if cfg.Store.Restore == "" {
			cfg.Store.Restore = os.Getenv("WARREN_RESTORE")
		}
		return nil, nil
	}
	s := *cfg.Seed
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if s.StateDir != cfg.StateDir || s.RuntimeDir != cfg.RuntimeDir || s.Mesh != cfg.Mesh {
		return nil, errors.New("warren's configuration differs from its seed")
	}
	m := &managed{seed: s, launch: cfg.Launch}
	if !supervisor.ValidNonce(cfg.Launch) {
		return nil, errors.New("managed Warren needs a launch nonce")
	}
	if a := s.Attempt; a != nil {
		m.candidate = a.Phase == supervisor.PhaseChecked && a.Launched && a.Nonce == m.launch
		m.restoring = a.Phase == supervisor.PhaseRecovery && s.Warren.Launch == m.launch ||
			a.Phase == supervisor.PhaseRollback && a.Nonce == m.launch
	}
	if !m.candidate && !m.restoring && s.Warren.Launch != m.launch {
		return nil, errors.New("launch does not match the seed")
	}
	m.client = supervisor.NewClient(filepath.Join(s.RuntimeDir, "lifecycle.sock"))
	m.client.Launch = cfg.Launch
	cfg.Store.Schema = s.Warren.Schema
	cfg.Store.Restore = os.Getenv("WARREN_RESTORE")
	if m.restoring {
		if cfg.Store.Restore != s.Attempt.Snapshot {
			return nil, errors.New("restore does not match the seed")
		}
		cfg.Store.RestoreAttempt = s.Attempt.Digest
		if s.Attempt.Phase == supervisor.PhaseRollback {
			cfg.Store.Schema = s.Attempt.Schema
		}
	}
	if !m.restoring && cfg.Store.Restore != "" {
		return nil, errors.New("restore without a recovery phase")
	}
	if m.candidate {
		cfg.Store.Schema = 0
		cfg.Store.Takeover = true
		before := cfg.Store.BeforeMigrate
		cfg.Store.BeforeMigrate = func(snapshot store.Snapshot) error {
			if before != nil {
				if err := before(snapshot); err != nil {
					return err
				}
			}
			ev := supervisor.Event{Digest: s.Attempt.Digest, Phase: supervisor.PhaseMigrating, Snapshot: snapshot.ID}
			ctx, cancel := context.WithDeadline(context.Background(), s.Attempt.ReadyDeadline)
			defer cancel()
			for {
				if err := m.send(ctx, ev); err == nil {
					return nil
				}
				select {
				case <-ctx.Done():
					return fmt.Errorf("supervisor did not durably authorize migration: %w", ctx.Err())
				case <-time.After(200 * time.Millisecond):
				}
			}
		}
	}
	return m, nil
}

func (m *managed) send(ctx context.Context, event supervisor.Event) error {
	return m.client.Do(ctx, http.MethodPost, "event", event, nil)
}

func (m *managed) beforeServe(d *Daemon) error {
	e := d.node.Engine()
	if m.candidate {
		d.cfg.upgradeFault("before-candidate")
		intent, err := e.CoreIntent()
		if err != nil {
			return err
		}
		if intent.Dist != nil {
			err = d.candidateCommit(*m.seed.Attempt, intent)
		} else {
			err = e.CommitCore(*m.seed.Attempt)
		}
		if err != nil {
			return err
		}
		d.cfg.upgradeFault("after-candidate")
		return nil
	}
	if m.restoring {
		a := m.seed.Attempt
		if a.Phase == supervisor.PhaseRecovery {
			return e.FinishCore(a.Digest, "failed")
		}
		intent, err := e.CoreIntent()
		if err != nil || intent.Digest == "" {
			return err
		}
		return e.FinishCore(intent.Digest, "aborted")
	}
	if m.seed.Attempt == nil {
		if m.seed.Settled != nil {
			return m.settle(d, *m.seed.Settled)
		}
		intent, err := e.CoreIntent()
		if err != nil || intent.Digest == "" {
			return err
		}
		return e.FinishCore(intent.Digest, "aborted")
	}
	return nil
}

func (m *managed) report(d *Daemon) {
	ctx := d.ctx
	if !m.candidate && !m.restoring {
		return
	}
	a := m.seed.Attempt
	for ctx.Err() == nil {
		seed, err := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
		if err == nil && (seed.Attempt == nil || seed.Attempt.Digest != a.Digest) {
			return
		}
		if err == nil && m.restoring {
			err = m.send(ctx, supervisor.Event{Digest: a.Digest, Phase: "restored"})
		}
		if err == nil && m.candidate {
			err = m.send(ctx, supervisor.Event{Digest: a.Digest, Phase: supervisor.PhaseReady})
			if err == nil {
				err = m.confirm(d, a.Digest)
			}
			if err == nil {
				err = m.send(ctx, supervisor.Event{Digest: a.Digest, Phase: "confirmed"})
			}
		}
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// confirm obtains the journaled confirmation of a ready candidate: this
// node confirms its own attempt; a remote principal's attempt waits for the
// principal's confirm over a pipe opened after ready (its older channels
// are closed now). The supervisor enforces confirmDeadline on its clock.
func (m *managed) confirm(d *Daemon, digest string) error {
	e := d.node.Engine()
	principal, at, err := e.CoreReady(digest)
	if err != nil {
		return err
	}
	if principal == d.node.Self() {
		d.cfg.upgradeFault("before-confirmation")
		if err := e.ConfirmCore(digest); err != nil {
			return err
		}
		d.cfg.upgradeFault("after-confirmation")
		return nil
	}
	d.node.Peer().CloseSessions(principal, at)
	d.log.Info("Warren upgrade ready; waiting for the principal's confirm", "principal", d.node.NameOf(principal))
	d.cfg.upgradeFault("before-confirmation")
	for {
		intent, err := e.CoreIntent()
		if err != nil {
			return err
		}
		if intent.Digest != digest {
			return errors.New("the self-update attempt ended")
		}
		if intent.State == "confirmed" {
			d.cfg.upgradeFault("after-confirmation")
			return nil
		}
		select {
		case <-d.ctx.Done():
			return d.ctx.Err()
		case <-e.State().Changed:
		case <-time.After(time.Second):
		}
	}
}

func (m *managed) action(d *Daemon, ctx context.Context, action string, ev supervisor.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	seed, err := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
	if err != nil {
		return err
	}
	e := d.node.Engine()
	switch action {
	case "verify-intent":
		intent, err := e.CoreIntent()
		// The principal may be another key (a core Distribution); the
		// intent must be the one this node journaled.
		if err == nil && (ev.Intent == nil || intent.Intent != *ev.Intent || intent.Digest != ev.Digest || intent.State != "intent" || intent.Principal == "") {
			err = errors.New("intent was not journaled by this node")
		}
		return err
	case "probe":
		if seed.Attempt == nil || seed.Attempt.Digest != ev.Digest || seed.Attempt.Nonce != m.launch ||
			time.Since(time.Unix(0, d.heartbeat.Load())) > 10*time.Second {
			return errors.New("candidate reconciliation is not making progress")
		}
		return e.State().Err
	case "verify-ready":
		intent, err := e.CoreIntent()
		if err == nil && (intent.Digest != ev.Digest || (intent.State != "candidate" && intent.State != "confirmed")) {
			err = errors.New("candidate generation is not ready")
		}
		return err
	case "verify-confirmation":
		intent, err := e.CoreIntent()
		if err == nil && (intent.Digest != ev.Digest || intent.State != "confirmed") {
			err = errors.New("confirmation was not journaled")
		}
		return err
	case "verify-restored":
		if seed.Attempt == nil || seed.Attempt.Digest != ev.Digest ||
			(seed.Attempt.Phase != supervisor.PhaseRecovery && seed.Attempt.Phase != supervisor.PhaseRollback) {
			return errors.New("recovery attempt mismatch")
		}
		if seed.Attempt.Snapshot != "" {
			id, _, err := d.node.Store().Meta(store.RestoredAttemptMeta)
			if err != nil {
				return err
			}
			if id != seed.Attempt.Digest {
				return errors.New("snapshot was not restored")
			}
		}
		intent, err := e.CoreIntent()
		if err == nil && intent.Digest != "" {
			err = errors.New("self-update rollback is incomplete")
		}
		return err
	case "copy":
		if seed.Attempt == nil || seed.Attempt.Digest != ev.Digest || seed.Attempt.Phase != supervisor.PhaseIntent {
			return errors.New("copy is outside the intent phase")
		}
		intent, err := e.CoreIntent()
		if err != nil {
			return err
		}
		if intent.Digest != ev.Digest || intent.Binary != seed.Attempt.New || intent.PreGen != seed.Attempt.PreGen {
			return errors.New("copy attempt differs from journal")
		}
		return d.node.Store().UpgradeCopy(supervisor.CheckCopyPath(seed.StateDir, ev.Digest), "")
	case "drain":
		a := seed.Attempt
		if a == nil || a.Digest != ev.Digest || a.Phase != supervisor.PhaseChecked || a.Launched || seed.Warren.Launch != m.launch {
			return errors.New("drain is outside the checked phase")
		}
		go func() {
			time.Sleep(10 * time.Millisecond)
			d.stop()
		}()
		return nil
	case "rollback-check", "rollback-pin":
		if seed.Attempt != nil || seed.Settled != nil || !supervisor.ValidDigest(ev.Digest) || !supervisor.ValidSnapshot(ev.Snapshot) {
			return errors.New("rollback is unavailable")
		}
		if open, err := d.node.Store().OpenGuard(); err != nil || open {
			return errors.Join(err, errors.New("guard open or unavailable"))
		}
		if action == "rollback-pin" {
			return d.node.Store().PinOwned(ev.Snapshot, ev.Digest)
		}
		return d.node.Store().UpgradeCopy(supervisor.CheckCopyPath(seed.StateDir, ev.Digest), ev.Snapshot)
	case "settled":
		if seed.Settled == nil || *seed.Settled != ev {
			return errors.New("settlement differs from seed")
		}
		return m.settle(d, ev)
	default:
		return errors.New("unsupported supervisor action")
	}
}

func (m *managed) settle(d *Daemon, ev supervisor.Event) error {
	if ev.Phase != "rolled-back" {
		if err := d.node.Engine().FinishCore(ev.Digest, ev.Phase); err != nil {
			return err
		}
	}
	if ev.Snapshot != "" {
		if err := d.node.Store().Unpin(ev.Snapshot); err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
		if err := d.node.Store().SyncPins(); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return d.node.Engine().SetRequestHold("")
}

func (d *Daemon) stageCore(ctx context.Context, requested supervisor.Binary) (supervisor.Intent, error) {
	var intent supervisor.Intent
	m := d.managed
	if m == nil || !d.cfg.EnableTestUpgrade {
		return intent, errors.New("test self-update unavailable")
	}
	if err := requested.Verify(); err != nil {
		return intent, err
	}
	seed, err := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
	if err != nil {
		return intent, err
	}
	if seed.Attempt != nil || seed.Settled != nil || seed.Warren.Current == requested {
		return intent, errors.New("supervisor already has an attempt or requested binary")
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	d.cfg.upgradeFault("before-intent")
	intent, err = d.node.Engine().StageCore(requested)
	if err != nil {
		return intent, err
	}
	d.cfg.upgradeFault("after-intent")
	err = m.client.Do(ctx, http.MethodPost, "intent", intent, nil)
	if err != nil {
		// The response may have been lost after the supervisor committed.
		// Settle the question while still holding changeMu: a second post
		// queues behind any request still in flight at the supervisor and
		// the seed then says whether it was accepted.
		retry, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if retryErr := m.client.Do(retry, http.MethodPost, "intent", intent, nil); retryErr == nil {
			cancel()
			return intent, nil
		}
		cancel()
		seed, readErr := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
		if readErr != nil {
			return intent, errors.Join(err, readErr)
		}
		accepted := seed.Attempt != nil && seed.Attempt.Digest == intent.Digest ||
			seed.Settled != nil && seed.Settled.Digest == intent.Digest
		if !accepted {
			// No attempt matches, so the guard would stay open until the
			// next start. Abort the unmatched intent now.
			if abortErr := d.node.Engine().FinishCore(intent.Digest, "aborted"); abortErr != nil {
				err = errors.Join(err, abortErr)
			}
		}
		return intent, err
	}
	return intent, nil
}

func (d *Daemon) testUpgrade(w http.ResponseWriter, r *http.Request) {
	var b supervisor.Binary
	if err := upgrade.ReadJSONStrict(r, 16<<10, &b); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	intent, err := d.stageCore(r.Context(), b)
	if err != nil {
		upgrade.WriteError(w, 409, "self-update", err.Error())
		return
	}
	upgrade.WriteJSON(w, 202, intent)
}

func (cfg Config) upgradeFault(point string) {
	if cfg.EnableTestUpgrade && cfg.TestUpgradeFault != nil {
		cfg.TestUpgradeFault(point)
	}
}
