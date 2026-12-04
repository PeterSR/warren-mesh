package receive

import (
	"fmt"

	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

const maxProof = member.MaxDepth

// Admission is the sponsor's signed response to a join.
type Admission struct {
	Mesh    string            `json:"mesh"`
	Genesis object.Envelope   `json:"genesis"`
	Chain   []object.Envelope `json:"chain"`
}

func checkGenesis(mesh string, v *object.Version) error {
	b, err := v.EndorsementBody()
	if err != nil || v.Mesh != mesh || v.Object.Metadata.UID != mesh || v.Seq != 1 ||
		b.Subject != v.Signer || b.Claim != "member" || b.Expires != nil || b.Name == "" {
		return ErrProof
	}
	return nil
}

func verified(env object.Envelope) (*object.Version, error) {
	v, err := object.ParseVersion(env)
	if err != nil {
		return nil, err
	}
	if err := v.Verify(); err != nil {
		return nil, err
	}
	return v, nil
}

func checkPath(root, subject, mesh string, chain []object.Envelope) ([]*object.Version, error) {
	if len(chain) > maxProof {
		return nil, ErrProof
	}
	seen := map[string]bool{root: true}
	current := root
	path := make([]*object.Version, 0, len(chain))
	for _, env := range chain {
		v, err := verified(env)
		if err != nil {
			return nil, ErrProof
		}
		b, err := v.EndorsementBody()
		if err != nil || b.Claim != "member" || v.Signer != current || v.Mesh != mesh || seen[b.Subject] {
			return nil, ErrProof
		}
		current = b.Subject
		seen[current] = true
		path = append(path, v)
	}
	if current != subject {
		return nil, ErrProof
	}
	return path, nil
}

func validName(name string) bool {
	return object.IsDNSLabel(name) && len(name) <= object.MaxNodeScopedName
}

// Genesis initializes an empty node and pins the exact genesis endorsement.
func (e *Engine) Genesis(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mesh != "" || !validName(name) {
		return fmt.Errorf("%w: existing mesh or invalid name", ErrProof)
	}
	if e.clockAhead() {
		return ErrClockAhead
	}
	o := endorsement(e.Self(), object.EndorsementBody{Subject: e.Self(), Claim: "member", Name: name})
	t := e.clock.Now()
	mesh := object.UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, t)
	g, err := e.sign(o, false, 1, t, mesh)
	if err != nil {
		return err
	}
	return e.install(g, nil, name)
}

// Sponsor signs the admission selected by the host's admission policy. The
// caller supplies the authenticated joining key and approved name.
func (e *Engine) Sponsor(key, name, via string) (Admission, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return Admission{}, e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) {
		return Admission{}, ErrNotMember
	}
	if !validName(name) || object.CanonicalKey(key) != nil || key == e.Self() || e.view.Left(key) {
		return Admission{}, ErrProof
	}
	if path, ok := e.view.AdmissionPath(key, name); ok {
		return Admission{e.mesh, e.genesis.Envelope, path}, nil
	}
	if e.view.NameReserved(name, key) {
		return Admission{}, ErrNameTaken
	}
	if err := e.canSign(); err != nil {
		return Admission{}, err
	}
	chain, _ := e.view.Path(e.Self())
	o := endorsement(e.Self(), object.EndorsementBody{Subject: key, Claim: "member", Name: name, Via: via})
	if !e.view.CanSponsor(e.Self()) {
		return Admission{}, ErrSponsorCap
	}
	limits := e.db.Limits()
	stats, err := e.db.Stats()
	if err != nil {
		return Admission{}, e.failed(err)
	}
	if stats.BlobBytes >= limits.StoreBytes-limits.ReserveBytes {
		return Admission{}, &store.LimitError{What: "space for new admissions"}
	}
	v, err := e.publish(o, false)
	if err != nil {
		return Admission{}, err
	}
	return Admission{e.mesh, e.genesis.Envelope, append(chain, v.Envelope)}, nil
}

// Join pins the expected mesh after validating the genesis and the path to
// this key. The host authenticates the sponsor conveying that path.
func (e *Engine) Join(expectedMesh, sponsor, name string, admission Admission) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mesh != "" || expectedMesh == "" || expectedMesh != admission.Mesh || !validName(name) ||
		sponsor == e.Self() || object.CanonicalKey(sponsor) != nil {
		return ErrProof
	}
	g, err := verified(admission.Genesis)
	if err != nil || checkGenesis(expectedMesh, g) != nil {
		return ErrProof
	}
	if park, _ := object.ClockCheck(g, e.now()); park || e.clockAhead() {
		return ErrClockAhead
	}
	path, err := checkPath(g.Signer, e.Self(), expectedMesh, admission.Chain)
	if err != nil {
		return err
	}
	for _, v := range path {
		if park, _ := object.ClockCheck(v, e.now()); park {
			return ErrClockAhead
		}
	}
	if len(path) == 0 {
		return ErrProof
	}
	last := path[len(path)-1]
	b, _ := last.EndorsementBody()
	if b.Name != name {
		return ErrProof
	}
	return e.install(g, path, name)
}

func (e *Engine) install(g *object.Version, path []*object.Version, name string) error {
	for _, v := range append([]*object.Version{g}, path...) {
		if _, merge := object.ClockCheck(v, e.now()); merge {
			e.clock.Observe(v.HLC)
		}
	}
	// Genesis owns seq 1. Reserve it before allocating the name claim.
	if g.Signer == e.Self() {
		if err := e.db.RaiseSeq(1); err != nil {
			return e.failed(err)
		}
	}
	n, err := e.nextVersion(endorsement(e.Self(), object.EndorsementBody{Subject: e.Self(), Claim: "name", Value: name}), false, g.Mesh)
	if err != nil {
		return err
	}
	floor := e.clock.Last()
	m := &store.Mutation{
		Meta:     map[string]string{store.MetaMesh: g.Mesh, store.MetaGenesis: g.Digest.String()},
		HLCFloor: &floor, Retain: []string{g.Digest.String()},
	}
	path = append([]*object.Version{g}, path...)
	for _, v := range append(path, n) {
		m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope})
	}
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	e.mesh, e.genesis = g.Mesh, g
	if err := e.refresh(); err != nil {
		return err
	}
	e.signal()
	return nil
}
