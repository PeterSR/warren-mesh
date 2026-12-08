package daemon

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/receive"
)

type peerChange = peer.ChangeResult

// peerChanges turns the decisions of another node into changes.
func peerChanges(res []peer.ChangeResult) []Change {
	out := make([]Change, 0, len(res))
	for _, r := range res {
		c := Change{Kind: r.Identity.Kind, Name: r.Identity.Name, Digest: r.Digest,
			Outcome: r.Decision.Outcome, Reason: r.Decision.Reason, Generation: r.Decision.Gen}
		if c.Outcome == "" {
			c.Outcome = "undecided"
		}
		if r.Guard != nil {
			c.Guard = r.Guard.State
		}
		out = append(out, c)
	}
	return out
}

// Clock skew levels of `warren status`.
const (
	skewWarning = 2 * time.Second
	skewError   = 30 * time.Second
)

// PeerStatus is another member as this node sees it.
type PeerStatus struct {
	Key    string            `json:"key"`
	Name   string            `json:"name"`
	Active bool              `json:"active"`
	Left   bool              `json:"left,omitempty"`
	Up     bool              `json:"up"`
	Labels map[string]string `json:"labels"`
	// Offset is the peer's clock minus this node's, as last measured, with
	// the round trip of that measurement. Diagnostics only.
	Offset   string `json:"offset,omitempty"`
	RTT      string `json:"rtt,omitempty"`
	LastSeen string `json:"lastSeen,omitempty"`
	Clock    string `json:"clock,omitempty"` // ok, warning or error
}

// Peers lists every other reachable key with its local labels and clock.
func (d *Daemon) Peers() []PeerStatus {
	labels, _ := d.node.Store().PeerLabels()
	up := d.node.PeersUp()
	out := []PeerStatus{}
	for _, m := range d.node.Members() {
		if m.Key == d.node.Self() {
			continue
		}
		p := PeerStatus{Key: m.Key, Name: m.Name, Active: m.Active, Left: m.Left, Up: slices.Contains(up, m.Key), Labels: parseLabels(labels[m.Key])}
		if c, err := d.node.Store().PeerClock(m.Key); err == nil {
			p.Offset, p.RTT = c.Offset.Round(time.Millisecond).String(), c.RTT.Round(time.Millisecond).String()
			p.LastSeen = c.Seen.UTC().Format(time.RFC3339)
			p.Clock = "ok"
			if abs := c.Offset.Abs(); abs >= skewError {
				p.Clock = "error"
			} else if abs >= skewWarning {
				p.Clock = "warning"
			}
		}
		out = append(out, p)
	}
	return out
}

// LinkStatus is one Link in the status.
type LinkStatus struct {
	Program      string   `json:"program"`
	Up           bool     `json:"up"`
	Name         string   `json:"name,omitempty"`
	Address      string   `json:"address,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	// Note is a warning about this link that is not a fault, such as a config
	// that differs from the sponsor's.
	Note string `json:"note,omitempty"`
}

// Status is what `warren status` shows.
type Status struct {
	Node string `json:"node"`
	Key  string `json:"key"`
	Mesh string `json:"mesh"`
	// State is `no-mesh`, `active`, `leaving` (the Leave is not acknowledged
	// yet), `left` (this key has left; `warren mesh leave` wipes), `clock-ahead`
	// or `failed`.
	State      string                `json:"state"`
	Detail     string                `json:"detail,omitempty"`
	Members    int                   `json:"members"`
	Peers      []PeerStatus          `json:"peers"`
	Links      map[string]LinkStatus `json:"links"`
	Routes     []mesh.Route          `json:"routes"`
	Supervisor string                `json:"supervisor"`
	Programs   []ProgramStatus       `json:"programs"`
	Generation uint64                `json:"generation"`
	// Staged counts the objects waiting for init or join to be committed.
	Staged int `json:"staged"`
	// StagedUnreadable names the staged rows (Kind/name) that cannot be
	// read. They are not counted in Staged, so nothing waits on them;
	// `warren delete Kind/name` drops one.
	StagedUnreadable []string `json:"stagedUnreadable,omitempty"`
	// StaleBy lists committed objects whose deploying key the committed
	// NodePolicy no longer accepts (`warren delete --by <key>` removes them).
	StaleBy []receive.Deployment `json:"staleBy"`
	// NameConflicts are names more than one active member holds; they match
	// nothing until one of the holders leaves.
	NameConflicts map[string][]string `json:"nameConflicts,omitempty"`
	// Secrets lists every Program secrets entry and what this node delivers
	// for it, including epochs kept after the creator lost access.
	Secrets []SecretStatus `json:"secrets"`
	// StateRegressed counts own versions this node did not know and had to
	// override (a restored backup).
	StateRegressed uint64 `json:"stateRegressed,omitempty"`
	// Guards are the open lockout guards: remote generations waiting to
	// become ready or for their principal's confirm (remote commits are
	// held meanwhile).
	Guards []receive.GuardInfo `json:"guards,omitempty"`
	Store  struct {
		Bytes    int64 `json:"bytes"`
		Limit    int64 `json:"limit"`
		Versions int   `json:"versions"`
		Parked   int   `json:"parked"`
	} `json:"store"`
}

// Status collects the node's state.
func (d *Daemon) Status() Status {
	e := d.node.Engine()
	st := e.State()
	self := d.node.Self()
	s := Status{Node: d.node.Name(), Key: self, Mesh: st.Mesh, Peers: d.Peers(), Links: map[string]LinkStatus{},
		Routes: d.node.Routes(), Supervisor: d.sup.Supervisor(), Programs: d.Programs(), StaleBy: []receive.Deployment{},
		StateRegressed: st.StateRegressed, Secrets: d.SecretStatuses()}
	switch {
	case st.Err != nil:
		s.State, s.Detail = "failed", st.Err.Error()
	case st.Mesh == "":
		s.State = "no-mesh"
	case st.Members.Left(self):
		s.State, s.Detail = "left", "this key has left the mesh; `warren mesh leave` wipes its state"
		if plan, _, _ := d.node.Store().Meta("departure-inventory"); plan != "" {
			s.State, s.Detail = "leaving", "the Leave is signed; waiting for a peer to acknowledge it"
		}
	case st.Departing:
		s.State, s.Detail = "leaving", "the Leave is being signed"
	case st.ClockAhead:
		s.State, s.Detail = "clock-ahead", "the clock floor is ahead of the wall clock; nothing is signed until it passes or `warren node clock reset`"
	case !st.Members.Active(self):
		s.State, s.Detail = "not-member", "no live membership path leads to this key"
	default:
		s.State = "active"
	}
	for _, key := range st.Members.Keys() {
		if st.Members.Active(key) {
			s.Members++
		}
	}
	if c := st.Members.NameConflicts(); len(c) > 0 {
		s.NameConflicts = c
	}
	d.recMu.Lock()
	programs := map[string]string{}
	for id, prog := range d.run.links {
		programs[id] = prog
	}
	d.recMu.Unlock()
	servers := d.node.Links()
	for id, prog := range programs {
		l := LinkStatus{Program: prog}
		if srv := servers[id]; srv != nil {
			me, up := srv.Up()
			l.Capabilities = srv.Capabilities()
			l.Up, l.Name, l.Address = up, me.Name, me.Address
		}
		l.Note = d.linkNote(id)
		s.Links[id] = l
	}
	s.Generation, _ = d.node.Store().LastGen()
	if staged, err := d.node.Store().MetaByPrefix(stagedPrefix); err == nil {
		for key, v := range staged {
			if strings.TrimSpace(v) == "" {
				continue
			}
			var o object.Object
			if json.Unmarshal([]byte(v), &o) != nil {
				s.StagedUnreadable = append(s.StagedUnreadable, key)
				continue
			}
			s.Staged++
		}
		slices.Sort(s.StagedUnreadable)
	}
	if st.Mesh != "" && st.Err == nil {
		if stale, err := e.StaleBy(); err == nil && stale != nil {
			s.StaleBy = stale
		}
	}
	s.Guards = d.guardStatus()
	if stats, err := d.node.Store().Stats(); err == nil {
		s.Store.Bytes, s.Store.Versions = stats.BlobBytes, stats.Versions
	}
	s.Store.Limit = d.node.Store().Limits().StoreBytes
	if parked, err := d.node.Store().Parked(); err == nil {
		s.Store.Parked = len(parked)
	}
	return s
}
