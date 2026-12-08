package daemon

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Warren upgrades through Distributions: a verified core
// preset becomes a self-update attempt. The engine journals the intent and
// later commits the candidate generation; this side resolves the binary in
// the artifact store, hands the intent to the supervisor, and in the
// candidate supplies the preset's objects again.

// applyCore handles a verified, signed core bundle.
func (d *Daemon) applyCore(t receive.DistTarget, b *bundle.Bundle, platform string, wanted map[string]Want) (receive.DistResult, error) {
	res := receive.DistResult{Target: t, Core: true}
	h := b.Manifest.Header
	core, ok := h.ArtifactFor(h.Core, platform)
	if !ok {
		res.State, res.Detail = receive.DistNoPlatform, "the preset names no core for "+platform
		return res, nil
	}
	objs, err := rewritePaths(b.Manifest.Objects, b.Dir)
	if err != nil {
		res.State, res.Detail = receive.DistRefused, err.Error()
		return res, nil
	}
	e := d.node.Engine()
	if d.managed != nil && d.managed.seed.Warren.Current.SHA256 == core.SHA256 {
		// Already running this core: the preset's objects apply as a
		// plain bundle.
		return e.ApplyBundle(t, objs, platform)
	}
	if ok, stop, err := e.CoreCheck(t, platform); err != nil || !ok {
		return stop, err
	}
	if d.managed == nil {
		res.State, res.Detail = stateCoreUnavailable, "this Warren is not run by a supervisor that can replace it"
		return res, nil
	}
	path, err := d.artifacts().Use(core.SHA256)
	if errors.Is(err, artifact.ErrNotFound) {
		wanted[core.SHA256] = Want{SHA256: core.SHA256, Name: core.Name, URLs: core.URLs}
		res.State, res.Detail = stateWaitingArtifact, "sha256:"+core.SHA256
		return res, nil
	}
	if err != nil {
		return res, err
	}
	binary := supervisor.Binary{Path: path, SHA256: core.SHA256}
	if err := binary.Verify(); err != nil {
		res.State, res.Detail = receive.DistRefused, err.Error()
		return res, nil
	}
	seed, err := supervisor.ReadSeed(supervisor.SeedPath(d.managed.seed.StateDir))
	if err != nil {
		return res, err
	}
	if seed.Attempt != nil || seed.Settled != nil {
		res.State, res.Detail = receive.DistHeld, "self-update"
		return res, nil
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	intent, res, err := e.StageCoreDist(t, binary, objs, platform)
	if err != nil || intent.Digest == "" {
		return res, err
	}
	d.log.Info("Warren upgrade staged", "distribution", t.Name, "version", t.Version, "principal", d.node.NameOf(t.Creator))
	if err := d.postIntent(intent); err != nil {
		res.State, res.Detail = receive.DistHeld, "the supervisor did not take the attempt: "+err.Error()
	}
	return res, nil
}

// postIntent hands a journaled intent to the supervisor. A lost answer is
// settled by asking again; an intent the supervisor did not take is
// aborted, since no attempt will ever settle it.
func (d *Daemon) postIntent(intent supervisor.Intent) error {
	m := d.managed
	ctx, cancel := context.WithTimeout(d.ctx, 30*time.Second)
	defer cancel()
	err := m.client.Do(ctx, http.MethodPost, "intent", intent, nil)
	if err == nil {
		return nil
	}
	retry, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	if retryErr := m.client.Do(retry, http.MethodPost, "intent", intent, nil); retryErr == nil {
		return nil
	}
	seed, readErr := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
	if readErr != nil {
		return errors.Join(err, readErr)
	}
	if (seed.Attempt != nil && seed.Attempt.Digest == intent.Digest) || (seed.Settled != nil && seed.Settled.Digest == intent.Digest) {
		return nil
	}
	if abortErr := d.node.Engine().FinishCore(intent.Digest, "aborted"); abortErr != nil {
		err = errors.Join(err, abortErr)
	}
	return err
}

// candidateCommit commits a Distribution-staged attempt in the candidate.
func (d *Daemon) candidateCommit(a supervisor.Attempt, intent receive.CoreIntent) error {
	dir := filepath.Join(d.bundlesRoot(), intent.Dist.Target.Bundle)
	m, err := readExtracted(dir)
	if err != nil {
		return err
	}
	objs, err := rewritePaths(m.Objects, dir)
	if err != nil {
		return err
	}
	return d.node.Engine().CommitCoreDist(a, objs, platformName())
}
