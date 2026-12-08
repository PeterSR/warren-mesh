package supervisor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

func (r *runner) routes() *upgrade.Mux {
	mux := upgrade.NewMux()
	operator := func(f http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, req *http.Request) {
			if !Authorized(r.cfg.Seed.Token, req.Header.Get(AuthHeader)) {
				upgrade.WriteError(w, 403, "operator", "seed token required")
				return
			}
			f(w, req)
		}
	}
	reply := func(w http.ResponseWriter, err error) {
		if err != nil {
			upgrade.WriteError(w, 409, "attempt", err.Error())
			return
		}
		w.WriteHeader(204)
	}
	mux.HandleFunc("GET "+Prefix+"health", operator(func(w http.ResponseWriter, req *http.Request) {
		s := r.current()
		l := launchFor(s)
		proc, err := r.cfg.Backend.Inspect(req.Context(), l)
		if err == nil && !proc.Running {
			err = errors.New("Warren is not running")
		}
		if err == nil {
			var c *Client
			var hello Hello
			c, hello, err = r.cfg.ProgramConfig.connect(req.Context())
			if err == nil {
				c.Close()
				if !Authorized(l.Nonce, hello.Launch) {
					err = errors.New("Warren launch mismatch")
				}
			}
		}
		reply(w, err)
	}))
	mux.HandleFunc("GET "+Prefix+"logs", operator(func(w http.ResponseWriter, req *http.Request) {
		serveLogs(w, req, r.cfg.Seed.StateDir)
	}))
	mux.HandleFunc("POST "+Prefix+"rollback", operator(func(w http.ResponseWriter, req *http.Request) {
		var rollback Rollback
		if err := upgrade.ReadJSONStrict(req, 16<<10, &rollback); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		reply(w, r.rollback(req.Context(), rollback))
	}))
	mux.HandleFunc("POST "+Prefix+"stop", operator(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		open := r.seed.Attempt != nil
		if !open {
			r.haltRequested.Store(true)
		}
		r.mu.Unlock()
		if open {
			reply(w, errors.New("attempt open"))
			return
		}
		w.WriteHeader(204)
		time.AfterFunc(50*time.Millisecond, r.halt)
	}))
	mux.HandleFunc("POST "+Prefix+"intent", func(w http.ResponseWriter, req *http.Request) {
		s := r.current()
		if !Authorized(s.Warren.Launch, req.Header.Get(LaunchHeader)) {
			upgrade.WriteError(w, 403, "launch", "current Warren launch required")
			return
		}
		var intent Intent
		if err := upgrade.ReadJSONLenient(req, 16<<10, &intent); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		reply(w, r.intent(req.Context(), s, intent))
	})
	mux.HandleFunc("POST "+Prefix+"event", func(w http.ResponseWriter, req *http.Request) {
		s := r.current()
		if s.Attempt == nil || !Authorized(launchFor(s).Nonce, req.Header.Get(LaunchHeader)) {
			upgrade.WriteError(w, 403, "launch", "active Warren attempt launch required")
			return
		}
		var e Event
		if err := upgrade.ReadJSONLenient(req, 16<<10, &e); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		reply(w, r.event(req.Context(), s, e))
	})
	return mux
}

func (r *runner) intent(ctx context.Context, s Seed, i Intent) error {
	r.rollbackMu.Lock()
	defer r.rollbackMu.Unlock()
	lock, err := fsutil.TryLockFile(SwitchLockPath(r.cfg.Seed.StateDir))
	if err != nil {
		return fmt.Errorf("supervisor switch in progress: %w", err)
	}
	defer lock.Close()
	if s.Attempt != nil {
		return errors.New("attempt open")
	}
	if s.Settled != nil || !ValidDigest(i.Digest) || i.Binary.Validate() != nil || i.Binary == s.Warren.Current {
		return errors.New("invalid or unsettled attempt")
	}
	// The old Warren already committed the intent. The copy callback
	// independently checks its entire staged record before executing a
	// candidate. Bind the seed attempt to the request's exact fields.
	ev := Event{Digest: i.Digest, Phase: PhaseIntent, Intent: &i}
	if err := r.call(ctx, s.Warren.Launch, "verify-intent", ev); err != nil {
		return err
	}
	return r.change(s, func(s *Seed) {
		s.Attempt = &Attempt{Digest: i.Digest, Old: s.Warren.Current, OldNonce: s.Warren.Launch, New: i.Binary, PreGen: i.PreGen, Nonce: Nonce(), Phase: PhaseIntent}
	})
}

func (r *runner) event(ctx context.Context, s Seed, e Event) error {
	a := s.Attempt
	if e.Digest != a.Digest || e.Intent != nil || (e.Phase != PhaseMigrating && e.Snapshot != "") {
		return errors.New("attempt identity mismatch")
	}
	proc, err := r.cfg.Backend.Inspect(ctx, launchFor(s))
	if err != nil || !proc.Running {
		return errors.Join(err, errors.New("event launch is not running"))
	}
	now := r.cfg.Now()
	switch e.Phase {
	case PhaseMigrating:
		// Only the checked candidate can acknowledge the durable snapshot.
		already := a.Phase == PhaseMigrating && a.Snapshot == e.Snapshot
		if (!already && a.Phase != PhaseChecked) || !a.Launched || expired(now, a.CheckedAt, a.ReadyDeadline) || !ValidSnapshot(e.Snapshot) {
			return errors.New("migration is outside the checked phase")
		}
		path, err := snapshotPath(s.StateDir, e.Snapshot)
		if err != nil {
			return err
		}
		if !already {
			fi, err := os.Stat(path)
			if err != nil || fi.ModTime().Before(a.CheckedAt.Truncate(time.Second)) {
				return errors.New("snapshot predates the checked candidate")
			}
			if err := r.change(s, func(s *Seed) {
				s.Attempt.Phase, s.Attempt.Snapshot = PhaseMigrating, e.Snapshot
			}); err != nil {
				return err
			}
		}
		return fsutil.WriteAtomic(path+".pin", []byte(a.Digest), 0o600)
	case PhaseReady:
		if a.Phase == PhaseReady || a.Phase == PhaseProbation {
			return nil
		}
		if a.Phase != PhaseMigrating || expired(now, a.CheckedAt, a.ReadyDeadline) {
			return errors.New("ready is outside the ready window")
		}
		if err := r.call(ctx, a.Nonce, "verify-ready", e); err != nil {
			return err
		}
		if expired(r.cfg.Now(), a.CheckedAt, a.ReadyDeadline) {
			return errors.New("ready deadline passed")
		}
		return r.change(s, func(s *Seed) {
			s.Attempt.Phase = PhaseReady
			s.Attempt.ReadyAt = r.cfg.Now()
			s.Attempt.ConfirmDeadline = s.Attempt.ReadyAt.Add(r.cfg.ConfirmWindow)
		})
	case "confirmed":
		if (a.Phase != PhaseReady && a.Phase != PhaseProbation) || expired(now, a.ReadyAt, a.ConfirmDeadline) {
			return errors.New("confirmation is outside the confirm window")
		}
		if err := r.call(ctx, a.Nonce, "verify-confirmation", e); err != nil {
			return err
		}
		if expired(r.cfg.Now(), a.ReadyAt, a.ConfirmDeadline) {
			return errors.New("confirmation deadline passed")
		}
		return r.change(s, func(s *Seed) { s.Attempt.Confirmed = true })
	case "restored":
		if a.Phase != PhaseRecovery && a.Phase != PhaseRollback {
			return errors.New("restore is outside the recovery phase")
		}
		if err := r.call(ctx, launchFor(s).Nonce, "verify-restored", e); err != nil {
			return err
		}
		return r.change(s, func(s *Seed) {
			phase := "failed"
			if a.Phase == PhaseRollback {
				phase = "rolled-back"
				if a.Previous {
					s.Warren.Previous = a.Old
				}
				s.Warren.Current, s.Warren.Launch = a.New, a.Nonce
				s.Warren.Schema = a.Schema
			}
			s.Settled = &Event{Digest: a.Digest, Phase: phase, Snapshot: a.Snapshot}
			s.Attempt = nil
		})
	default:
		return errors.New("invalid Warren event")
	}
}

var snapshotName = regexp.MustCompile(`^warren\.db\.[0-9]+-[0-9]+\.([a-f0-9]{16})$`)

func snapshotPath(state, id string) (string, error) {
	if id != "" && !ValidSnapshot(id) {
		return "", errors.New("expected a snapshot ID")
	}
	dir := filepath.Join(state, "snapshots")
	files, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	var selected string
	var ids []string
	paths := map[string]string{}
	for _, file := range files {
		m := snapshotName.FindStringSubmatch(file.Name())
		if len(m) == 0 || !file.Type().IsRegular() {
			continue
		}
		if paths[m[1]] != "" {
			return "", errors.New("duplicate snapshot ID")
		}
		ids = append(ids, m[1])
		paths[m[1]] = file.Name()
	}
	if id == "" && len(ids) != 0 {
		selected = slices.Max(ids)
	} else {
		selected = id
	}
	if paths[selected] == "" {
		return "", errors.New("snapshot is gone")
	}
	return filepath.Join(dir, paths[selected]), nil
}

func (r *runner) rollback(ctx context.Context, req Rollback) error {
	r.rollbackMu.Lock()
	defer r.rollbackMu.Unlock()
	lock, err := fsutil.TryLockFile(SwitchLockPath(r.cfg.Seed.StateDir))
	if err != nil {
		return fmt.Errorf("supervisor switch in progress: %w", err)
	}
	defer lock.Close()
	s := r.current()
	if s.Attempt != nil || s.Settled != nil {
		return errors.New("attempt open")
	}
	path, err := snapshotPath(s.StateDir, req.Snapshot)
	if err != nil {
		return err
	}
	id := snapshotName.FindStringSubmatch(filepath.Base(path))[1]
	var schema int
	if _, err := fmt.Fscanf(strings.NewReader(filepath.Base(path)), "warren.db.%d-", &schema); err != nil {
		return err
	}
	b := s.Warren.Current
	if req.Previous {
		b = s.Warren.Previous
		if b == (Binary{}) {
			return errors.New("no previous Warren binary")
		}
	}
	digest := "sha256:" + Nonce()
	ev := Event{Digest: digest, Phase: PhaseRollback, Snapshot: id}
	if err := r.call(ctx, s.Warren.Launch, "rollback-check", ev); err != nil {
		return err
	}
	copy := CheckCopyPath(s.StateDir, digest)
	defer os.Remove(copy)
	defer os.Remove(copy + ".journal")
	if err := r.check(ctx, b, copy, copy+".journal", true); err != nil {
		suffix := ""
		if !req.Previous && s.Warren.Previous != (Binary{}) {
			suffix = "; try --previous"
		}
		return fmt.Errorf("selected binary cannot replay snapshot %s: %w%s", id, err, suffix)
	}
	if err := r.call(ctx, s.Warren.Launch, "rollback-pin", ev); err != nil {
		return err
	}
	return r.change(s, func(s *Seed) {
		s.Attempt = &Attempt{Digest: digest, Old: s.Warren.Current, OldNonce: s.Warren.Launch, New: b, Nonce: Nonce(),
			Phase: PhaseRollback, Snapshot: id, Previous: req.Previous, Schema: schema}
	})
}

// Remove abandoned provisional pins after an interrupted rollback request.
// The previous supervisor held the runtime lock while writing them.
func cleanPins(s Seed) error {
	dir := filepath.Join(s.StateDir, "snapshots")
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, file := range files {
		base, ok := strings.CutSuffix(file.Name(), ".pin")
		if !ok || !snapshotName.MatchString(base) || !file.Type().IsRegular() {
			continue
		}
		path := filepath.Join(dir, file.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		owner := string(raw)
		if !ValidDigest(owner) || (s.Attempt != nil && s.Attempt.Digest == owner) ||
			(s.Settled != nil && s.Settled.Digest == owner) {
			continue
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return fsutil.SyncDir(dir)
}
