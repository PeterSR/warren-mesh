// Package supapi serves Warren's side of supervisor contract v2.
package supapi

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/grammar"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
)

type Config struct {
	Mesh, Token, Launch string
	Instance            func(supervisor.InstanceRequest, string) (bool, error)
	Action              func(context.Context, string, supervisor.Event) error
	OnStatus            func([]supervisor.Status)
	// Now is the clock the server observes with; time.Now when nil. Its
	// readings should carry a monotonic reading (time.Now does).
	Now         func() time.Time
	Independent func(string) bool
	// Wrap, when set, wraps the handler of every request the server
	// answers, so a caller can count them or refuse them while it shuts down.
	Wrap func(http.Handler) http.Handler
	// Log, when set, is told of a report that is refused, at most once a
	// minute.
	Log *slog.Logger
}

type Server struct {
	cfg Config
	mu  sync.Mutex
	// refusedAt is when a refused report was last logged.
	refusedAt time.Time
	desired   []supervisor.Program
	ready     bool
	status    []supervisor.Status
	// observed is what the server itself has seen of running instances,
	// from the reports it received (see observe).
	observed map[obsKey]*obs
	// procs is when the server first saw each running process.
	procs    map[procKey]time.Time
	sessions map[net.Conn]session
}

type session struct {
	id, name string
	primary  bool
	// desiredAt is when the server last served this session its desired
	// Programs: every pass of the supervisor starts with it.
	desiredAt time.Time
	// reported is when this session's last report arrived: its next pass
	// began after that.
	reported time.Time
}
type connKey struct{}

func New(cfg Config) *Server {
	return &Server{cfg: cfg, sessions: map[net.Conn]session{}}
}

func (s *Server) SetDesired(programs []supervisor.Program) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.desired = append([]supervisor.Program{}, programs...)
	s.ready = true
}

// Instances is the last report without its ended instances: those that
// are starting, running, stopping or failed, and the entries of programs
// that have none.
func (s *Server) Instances() []supervisor.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.instances()
}

func (s *Server) instances() []supervisor.Status {
	return slices.DeleteFunc(slices.Clone(s.status), func(st supervisor.Status) bool { return st.State == supervisor.StateEnded })
}

// obsKey identifies one run of one instance: a restart changes the PID and
// the start, so a program that crashes and is started again is a new run.
type obsKey struct {
	id, instance, spec string
	pid                int
	since              int64
}

func keyOf(st supervisor.Status) obsKey {
	return obsKey{id: st.ID, instance: st.Instance, spec: st.Spec, pid: st.PID, since: st.Since.UnixNano()}
}

// procKey identifies one process: a run without its spec. A supervisor that
// reports a process it already reported under another spec has not started
// anything. A report with neither a PID nor a start names nothing about the
// process, so only the spec tells one from the next there.
type procKey struct {
	id, instance, spec string
	pid                int
	since              int64
}

func procOf(st supervisor.Status) procKey {
	k := procKey{id: st.ID, instance: st.Instance, pid: st.PID, since: st.Since.UnixNano()}
	if st.PID == 0 && st.Since.IsZero() {
		k.spec = st.Spec
	}
	return k
}

// obs is what the server saw of one run: first is a time by which it had
// seen it running, last a time at which it certainly saw it running again.
type obs struct{ first, last time.Time }

// Observed is what the server has seen of runs of instances, as of one
// report.
type Observed struct {
	runs  map[obsKey]Seen
	procs map[procKey]time.Time
}

// Seen is what the server saw of a run: how long it has seen it going, when
// it first saw the run, and when it first saw the process (the same instance,
// PID and start under whatever spec it was reported with).
type Seen struct {
	Ran      time.Duration
	First    time.Time
	FirstRun time.Time
}

// Seen is what the server has seen of the run st describes, and false when it
// has not seen it running. First is of the process, so a process seen before
// some moment cannot become a new one by being reported with another spec.
func (o Observed) Seen(st supervisor.Status) (Seen, bool) {
	v, ok := o.runs[keyOf(st)]
	if !ok {
		return Seen{}, false
	}
	v.First = o.procs[procOf(st)]
	return v, true
}

// logRefused logs a refused status report at warning level, at most once a
// minute: the supervisor tries again at once, and a line each time would
// bury the log.
func (s *Server) logRefused(entries int) {
	if s.cfg.Log == nil {
		return
	}
	s.mu.Lock()
	now := s.now()
	skip := !s.refusedAt.IsZero() && now.Sub(s.refusedAt) < time.Minute
	if !skip {
		s.refusedAt = now
	}
	s.mu.Unlock()
	if !skip {
		s.cfg.Log.Warn("refused a supervisor status report", "entries", entries, "limit", MaxReportEntries)
	}
}

func (s *Server) now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

// observe takes a report received at recv, whose passes began at or after
// lower (every inspection in it happened after that time; zero when that is
// not known). The program's start and the supervisor's clock are not
// trusted: a run counts for as long as the server's own clock says between
// the first report that had it running and the start of the pass of a later
// report that had the same run running again. Both ends err towards a
// shorter run: the first sighting is stamped when its report arrived, the
// last when its pass began. A report whose pass start is not known (the first
// of a session that asked for nothing) may start a run but never extends
// one, since it may have inspected anything since the last report that did. A
// report that carries an error for an instance only re-sends what was last
// known of it, so it is no sighting; the run stays as it was. An instance
// that is absent, or in another state, loses its record (s.mu held).
func (s *Server) observe(instances []supervisor.Status, recv, lower time.Time) {
	next := map[obsKey]*obs{}
	nextProcs := map[procKey]time.Time{}
	for _, st := range instances {
		if st.State != supervisor.StateRunning {
			continue
		}
		k, pk := keyOf(st), procOf(st)
		o := s.observed[k]
		switch {
		case st.Error != "":
			if o == nil {
				continue
			}
		case o == nil:
			last := lower
			if last.IsZero() {
				last = recv
			}
			o = &obs{first: recv, last: last}
		default:
			if lower.After(o.last) {
				o.last = lower
			}
		}
		next[k] = o
		if first, ok := s.procs[pk]; ok {
			nextProcs[pk] = first
		} else {
			nextProcs[pk] = recv
		}
	}
	s.observed, s.procs = next, nextProcs
}

// Report is Instances with what the server has observed of them. A status
// says what was true when it was sent, so health is judged from the
// observations, never from the start time the supervisor reports.
func (s *Server) Report() ([]supervisor.Status, Observed) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := Observed{runs: map[obsKey]Seen{}, procs: maps.Clone(s.procs)}
	for k, o := range s.observed {
		seen.runs[k] = Seen{Ran: max(o.last.Sub(o.first), 0), FirstRun: o.first}
	}
	return s.instances(), seen
}

// Status is each program's representative entry of the last report: its
// current instance (the supervisor's own routing choice, even if it is not
// live), else a live instance before one that is not, the newest first, else
// its entry without an instance. Ended instances are history and never
// represent a program.
func (s *Server) Status() map[string]supervisor.Status {
	return Representatives(s.Instances())
}

// IsLive says whether an instance is starting, running or stopping.
func IsLive(st supervisor.Status) bool {
	return st.State == supervisor.StateStarting || st.State == supervisor.StateRunning || st.State == supervisor.StateStopping
}

// Representatives picks each program's entry from instances (see Status).
func Representatives(instances []supervisor.Status) map[string]supervisor.Status {
	out := map[string]supervisor.Status{}
	for _, st := range instances {
		old, exists := out[st.ID]
		// The current instance always represents the program. Between
		// others, a live one beats one that is not, whatever Since says.
		better := IsLive(st) != IsLive(old) && IsLive(st) || IsLive(st) == IsLive(old) && st.Since.After(old.Since)
		if !exists || st.Current || (!old.Current && better) {
			out[st.ID] = st
		}
	}
	return out
}

func (s *Server) Supervisor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sess := range s.sessions {
		if sess.primary {
			return sess.name
		}
	}
	return ""
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	var handler http.Handler = s.routes()
	if s.cfg.Wrap != nil {
		handler = s.cfg.Wrap(handler)
	}
	srv := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return context.WithValue(ctx, connKey{}, conn)
		},
		ConnState: func(conn net.Conn, state http.ConnState) {
			if state == http.StateClosed {
				s.mu.Lock()
				delete(s.sessions, conn)
				s.mu.Unlock()
			}
		},
	}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) routes() *upgrade.Mux {
	mux := upgrade.NewMux()
	mux.HandleFunc("POST "+supervisor.Prefix+"handshake", func(w http.ResponseWriter, r *http.Request) {
		var req supervisor.Handshake
		if err := upgrade.ReadJSONLenient(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		if req.Contract != supervisor.Contract {
			upgrade.WriteError(w, 426, "unsupported", "supervisor contract 2 required")
			return
		}
		if req.Name == "" || len(req.Name) > 64 || req.Backend == "" || len(req.Backend) > 64 || len(req.Version) > 64 {
			upgrade.WriteError(w, 400, "handshake", "invalid supervisor name, backend or version")
			return
		}
		primary := s.cfg.Token == "" || supervisor.Authorized(s.cfg.Token, req.Token)
		independent := !primary && req.Token == "" && s.cfg.Independent != nil && s.cfg.Independent(req.Name)
		if !primary && !independent {
			upgrade.WriteError(w, 403, "supervisor", "seed token required")
			return
		}
		conn, _ := r.Context().Value(connKey{}).(net.Conn)
		id := supervisor.Nonce()
		s.mu.Lock()
		s.sessions[conn] = session{id: id, name: req.Name, primary: primary}
		s.mu.Unlock()
		launch := ""
		if primary {
			launch = s.cfg.Launch
		}
		w.Header().Set(supervisor.SessionHeader, id)
		upgrade.WriteJSON(w, 200, supervisor.Hello{Mesh: s.cfg.Mesh, Launch: launch, Contract: supervisor.Contract, Independent: independent})
	})
	handle := func(pattern string, f http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			conn, _ := r.Context().Value(connKey{}).(net.Conn)
			s.mu.Lock()
			sess := s.sessions[conn]
			s.mu.Unlock()
			if !sess.primary || !supervisor.Authorized(sess.id, r.Header.Get(supervisor.SessionHeader)) {
				upgrade.WriteError(w, 403, "supervisor", "handshake required on this connection")
				return
			}
			f(w, r)
		})
	}
	handle("GET "+supervisor.Prefix+"desired", func(w http.ResponseWriter, r *http.Request) {
		conn, _ := r.Context().Value(connKey{}).(net.Conn)
		s.mu.Lock()
		ready, desired := s.ready, s.desired
		if sess, ok := s.sessions[conn]; ok {
			sess.desiredAt = s.now()
			s.sessions[conn] = sess
		}
		s.mu.Unlock()
		if !ready {
			upgrade.WriteError(w, 503, "not-ready", "Warren is starting")
			return
		}
		upgrade.WriteJSON(w, 200, supervisor.Desired{Programs: desired})
	})
	handle("PUT "+supervisor.Prefix+"status", func(w http.ResponseWriter, r *http.Request) {
		var req supervisor.StatusReport
		if err := upgrade.ReadJSONLenient(r, 4<<20, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		if req.Instances == nil || !validStatus(req.Instances) {
			s.logRefused(len(req.Instances))
			upgrade.WriteError(w, 400, "status", "invalid instance status")
			return
		}
		boundStatus(req.Instances)
		conn, _ := r.Context().Value(connKey{}).(net.Conn)
		s.mu.Lock()
		// The clock is read under the lock so that reports are stamped in
		// the order they are stored.
		recv := s.now()
		// The pass that made this report began after the previous report
		// of this session was sent, and after its desired Programs were
		// served.
		sess := s.sessions[conn]
		lower := sess.reported
		if sess.desiredAt.After(lower) {
			lower = sess.desiredAt
		}
		if lower.After(recv) {
			lower = recv
		}
		sess.reported = recv
		if _, ok := s.sessions[conn]; ok {
			s.sessions[conn] = sess
		}
		s.status = req.Instances
		s.observe(req.Instances, recv, lower)
		s.mu.Unlock()
		if s.cfg.OnStatus != nil {
			s.cfg.OnStatus(req.Instances)
		}
		w.WriteHeader(204)
	})
	handle("POST "+supervisor.Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		var req supervisor.InstanceRequest
		if err := upgrade.ReadJSONLenient(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		var program supervisor.Program
		s.mu.Lock()
		for _, p := range s.desired {
			if p.Name == req.Program {
				program = p
				break
			}
		}
		s.mu.Unlock()
		if program.Name == "" || !supervisor.ValidInstance(req.Instance) || !supervisor.ValidNonce(req.Launch) {
			upgrade.WriteError(w, 400, "instance", "invalid instance identity")
			return
		}
		ready := ""
		if program.Spec.Replace != nil {
			ready = program.Spec.Replace.Ready
		}
		if s.cfg.Instance == nil {
			upgrade.WriteError(w, 409, "instance", "instances are unavailable")
			return
		}
		ok, err := s.cfg.Instance(req, ready)
		if err != nil {
			upgrade.WriteError(w, 409, "instance", err.Error())
			return
		}
		upgrade.WriteJSON(w, 200, map[string]bool{"ready": ok})
	})
	for _, action := range []string{"copy", "drain", "verify-intent", "settled", "rollback-check", "rollback-pin", "verify-ready", "probe", "verify-confirmation", "verify-restored"} {
		handle("POST "+supervisor.Prefix+action, func(w http.ResponseWriter, r *http.Request) {
			var event supervisor.Event
			if err := upgrade.ReadJSONLenient(r, 64<<10, &event); err != nil {
				upgrade.WriteBodyError(w, err)
				return
			}
			if s.cfg.Action == nil {
				upgrade.WriteError(w, 409, "unmanaged", "Warren is not managed")
				return
			}
			if err := s.cfg.Action(r.Context(), action, event); err != nil {
				upgrade.WriteError(w, 409, "attempt", err.Error())
				return
			}
			w.WriteHeader(204)
		})
	}
	return mux
}

// MaxStatusText bounds the text of an instance's status, an error or an exit
// reason. Warren shows it in Statuses the whole mesh reads, and an oversized
// one would fail them. A longer text is cut on a character boundary and ends
// in "...", not refused: one long error must not hide the rest of the report,
// the sightings that health is judged from included. The SDK cuts to 512
// bytes and adds its own "..."; that is kept as it is.
const MaxStatusText = 512

// MaxSignalText bounds an exit's signal, which is a name such as SIGKILL.
const MaxSignalText = 32

// MaxReportEntries bounds the entries of one report (the SDK sends longer
// ones in batches). A report over it is refused (400), and the refusal is
// logged: nothing in a report that is accepted is ever dropped, because what
// Warren tracks (live instances, ended ones to clean up) is judged from all
// of it.
const MaxReportEntries = supervisor.MaxReportEntries

const cutMarker = "..."

// cutText is s as valid UTF-8, cut to MaxStatusText on a character boundary
// with a marker when it is longer. Invalid bytes become U+FFFD in every text.
func cutText(s string) string {
	if len(s) > MaxStatusText && !(len(s) <= MaxStatusText+len(cutMarker) && strings.HasSuffix(s, cutMarker)) {
		return object.CutUTF8(s, MaxStatusText-len(cutMarker)) + cutMarker
	}
	return object.CutUTF8(s, MaxStatusText+len(cutMarker))
}

// boundStatus cuts what Warren cannot publish: texts over the bound, a
// signal that is not a short name, and a digest that is not a digest (the
// entry then has no spec). It cuts rather than refuses, so one odd entry never
// hides the report, and it drops no entry.
func boundStatus(status []supervisor.Status) {
	for i := range status {
		st := &status[i]
		st.Error = cutText(st.Error)
		if st.Spec != "" && !supervisor.ValidDigest(st.Spec) {
			st.Spec = ""
		}
		if st.LastExit != nil {
			st.LastExit.Reason = cutText(st.LastExit.Reason)
			st.LastExit.Signal = object.CutUTF8(st.LastExit.Signal, MaxSignalText)
		}
	}
}

func validStatus(status []supervisor.Status) bool {
	if len(status) > MaxReportEntries {
		return false
	}
	seen, current := map[[2]string]bool{}, map[string]bool{}
	for _, st := range status {
		switch st.State {
		case supervisor.StateStarting, supervisor.StateRunning, supervisor.StateStopped, supervisor.StateFailed:
		case supervisor.StateStopping, supervisor.StateEnded:
			// Only an instance stops or ends.
			if st.Instance == "" {
				return false
			}
		default:
			return false
		}
		key := [2]string{st.ID, st.Instance}
		if !grammar.Label(st.ID) || seen[key] || st.PID < 0 || st.Restarts < 0 ||
			(st.Instance != "" && (!supervisor.ValidInstance(st.Instance) || !supervisor.ValidNonce(st.Launch))) ||
			(st.Current && (st.Instance == "" || st.State != supervisor.StateRunning || current[st.ID])) {
			return false
		}
		seen[key] = true
		if st.Current {
			current[st.ID] = true
		}
	}
	return true
}

// ServeConn takes the initially connected supervisor stream. The ordinary
// socket remains available for an authenticated reconnection after EOF.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) error {
	return s.Serve(ctx, &singleConn{Conn: conn, done: make(chan struct{})})
}

type singleConn struct {
	net.Conn
	accepted bool
	done     chan struct{}
	once     sync.Once
}

func (s *singleConn) Accept() (net.Conn, error) {
	if !s.accepted {
		s.accepted = true
		return s.Conn, nil
	}
	<-s.done
	return nil, net.ErrClosed
}
func (s *singleConn) Addr() net.Addr { return s.Conn.LocalAddr() }
func (s *singleConn) Close() error {
	s.once.Do(func() { close(s.done) })
	return s.Conn.Close()
}
