// Package supapi serves Warren's side of supervisor contract v2.
package supapi

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/grammar"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
)

type Config struct {
	Mesh, Token, Launch string
	Instance            func(supervisor.InstanceRequest, string) (bool, error)
	Action              func(context.Context, string, supervisor.Event) error
	OnStatus            func([]supervisor.Status)
	Independent         func(string) bool
	// Wrap, when set, wraps the handler of every request the server
	// answers, so a caller can count them or refuse them while it shuts down.
	Wrap func(http.Handler) http.Handler
}

type Server struct {
	cfg      Config
	mu       sync.Mutex
	desired  []supervisor.Program
	ready    bool
	status   []supervisor.Status
	reported time.Time // when status was received
	sessions map[net.Conn]session
}

type session struct {
	id, name string
	primary  bool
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
	instances, _ := s.Report()
	return instances
}

// Report is Instances with when the supervisor sent them. A status says what
// was true then, not now, so a health check measures a program's run up to
// that time.
func (s *Server) Report() ([]supervisor.Status, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(s.status), func(st supervisor.Status) bool { return st.State == supervisor.StateEnded }), s.reported
}

// Status is each program's representative entry of the last report: its
// current instance, else its newest one, else its entry without an
// instance. Ended instances are history and never represent a program.
func (s *Server) Status() map[string]supervisor.Status {
	return Representatives(s.Instances())
}

// Representatives picks each program's entry from instances (see Status).
func Representatives(instances []supervisor.Status) map[string]supervisor.Status {
	out := map[string]supervisor.Status{}
	for _, st := range instances {
		old, exists := out[st.ID]
		if !exists || st.Current || (!old.Current && st.Since.After(old.Since)) {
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
		s.mu.Lock()
		ready, desired := s.ready, s.desired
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
			upgrade.WriteError(w, 400, "status", "invalid instance status")
			return
		}
		s.mu.Lock()
		s.status = req.Instances
		s.reported = time.Now()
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

func validStatus(status []supervisor.Status) bool {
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
