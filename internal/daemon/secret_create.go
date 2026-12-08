package daemon

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/seal"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// The creator's side of Secrets.
// A Secret is sealed only by the node that created it: `warren secret
// create` writes values, and while the creator runs it keeps the recipients
// equal to the active members its `nodes` select. A newly selected member is
// added with the same epoch (the data key sealed to it); a member that is no
// longer selected (deselected, revoked, left) makes a new epoch with a fresh
// data key that it does not get.

// secretInput is a change an operator asks for. A nil field keeps what the
// current version has.
type secretInput struct {
	Nodes    selector.NodeSelectors
	Programs *[]string
	Data     map[string][]byte
	// Program is set for a Secret a Program makes through store.sock: it is
	// sealed to this node only, lists that Program and nothing else, and
	// carries warren/by: local:<program>. A Secret of that name that does
	// not carry the annotation is refused (receive.ErrStoreAccess).
	Program string
}

var errSecretChanged = errors.New("the Secret changed while it was being sealed; try again")

// ownSecret is this node's live version of its Secret name, or nil.
func (d *Daemon) ownSecret(name string) (*object.Version, error) {
	id := object.Identity{Kind: object.KindSecret, Scope: d.node.Self(), Name: name}
	row, v, err := d.node.Store().VersionBlob(id.Key(), d.node.Self())
	if errors.Is(err, store.ErrNotFound) || (err == nil && row.Tomb) {
		return nil, nil
	}
	return v, err
}

func digestOf(v *object.Version) string {
	if v == nil {
		return ""
	}
	return v.Digest.String()
}

// sealSecret publishes a version of this node's Secret name when in asks
// for a change, or (in nil) when the selected members differ from the
// recipients. It returns nil when nothing had to change. secretMu held.
func (d *Daemon) sealSecret(name string, in *secretInput) (*object.Version, error) {
	self := d.node.Self()
	prev, err := d.ownSecret(name)
	if err != nil {
		return nil, err
	}
	var cur receive.SecretSpec
	if prev != nil {
		spec, err := receive.ParseSecret(prev)
		if err != nil {
			return nil, err
		}
		cur = *spec
	}
	nodes, programs := cur.Nodes, cur.Programs
	if in != nil && in.Program != "" {
		if prev != nil && prev.Object.Metadata.Annotations[object.AnnBy] != receive.LocalSecretBy(in.Program) {
			return nil, receive.ErrStoreAccess
		}
		nodes = selector.NodeSelectors{{Keys: []string{self}}}
		programs = []string{in.Program}
	} else if in != nil {
		if prev != nil && strings.HasPrefix(prev.Object.Metadata.Annotations[object.AnnBy], "local:") && (in.Nodes != nil || in.Programs != nil) {
			return nil, refuse(400, "bad-request", "a Secret a program made stays sealed to this node and listed for that program; reveal or delete it instead")
		}
		if in.Nodes != nil {
			nodes = in.Nodes
		}
		if in.Programs != nil {
			programs = *in.Programs
		}
		if prev == nil && in.Data == nil {
			return nil, refuse(400, "bad-request", "a new Secret needs its values")
		}
	} else if prev == nil {
		return nil, nil
	}
	if len(nodes) == 0 {
		return nil, refuse(400, "bad-request", "a Secret needs nodes: member keys or endorsed claims")
	}
	if err := nodes.ValidateIn(selector.Restricted | selector.MeshScoped); err != nil {
		return nil, refuse(400, "bad-request", "nodes: %w", err)
	}
	selected, err := d.node.Engine().SecretSelects(nodes)
	if err != nil {
		return nil, err
	}
	want := []string{self}
	for _, k := range selected {
		if k == self {
			continue
		}
		if _, err := seal.PublicKeyOf(k); err != nil {
			// A key nothing can be sealed to never becomes a recipient.
			continue
		}
		want = append(want, k)
	}
	slices.Sort(want)
	have := map[string]string{}
	for _, r := range cur.Recipients {
		have[r.Key] = r.Sealed
	}
	removed, added := false, false
	for k := range have {
		removed = removed || !slices.Contains(want, k)
	}
	for _, k := range want {
		added = added || have[k] == ""
	}
	newEpoch := prev == nil || removed || (in != nil && in.Data != nil)
	if in == nil && !newEpoch && !added {
		return nil, nil
	}

	// The values to encrypt under a new epoch, or the data key to seal
	// for the added recipients of the current one.
	var plain map[string][]byte
	var key []byte
	defer func() {
		zeroValues(plain)
		seal.Zero(key)
	}()
	switch {
	case in != nil && in.Data != nil:
		plain = in.Data
	case newEpoch:
		values, _, err := d.openSecret(prev)
		if err != nil {
			return nil, fmt.Errorf("open own Secret %s: %w", name, err)
		}
		plain = values
	default:
		if key, err = d.openSecretKey(prev, &cur); err != nil {
			return nil, fmt.Errorf("open own Secret %s: %w", name, err)
		}
	}
	mesh := d.node.Mesh()
	fill := func(uid string, now *object.Version) (object.Object, error) {
		if digestOf(now) != digestOf(prev) {
			return object.Object{}, errSecretChanged
		}
		spec := receive.SecretSpec{Nodes: nodes, Programs: programs}
		var epoch []byte
		if newEpoch {
			epoch = seal.NewEpoch()
			key = seal.NewKey()
		} else {
			if prev.Object.Metadata.UID != uid {
				return object.Object{}, errSecretChanged
			}
			epoch, err = base64.RawURLEncoding.DecodeString(cur.Epoch)
			if err != nil {
				return object.Object{}, err
			}
		}
		b := seal.Binding{Mesh: mesh, UID: uid, Epoch: epoch}
		spec.Epoch = base64.RawURLEncoding.EncodeToString(epoch)
		if newEpoch {
			spec.Data = map[string]string{}
			for n, v := range plain {
				enc, err := seal.EncryptValue(b, key, n, v)
				if err != nil {
					return object.Object{}, err
				}
				spec.Data[n] = enc
			}
		} else {
			spec.Data = cur.Data
		}
		for _, k := range want {
			sealed := have[k]
			if newEpoch || sealed == "" {
				if sealed, err = seal.SealKey(b, k, key); err != nil {
					return object.Object{}, err
				}
			}
			spec.Recipients = append(spec.Recipients, receive.SecretRecipient{Key: k, Sealed: sealed})
		}
		raw, err := json.Marshal(spec)
		if err != nil {
			return object.Object{}, err
		}
		o := object.Object{Spec: raw}
		if prev != nil {
			o.Metadata.Labels, o.Metadata.Annotations = prev.Object.Metadata.Labels, prev.Object.Metadata.Annotations
		}
		if in != nil && in.Program != "" {
			o.Metadata.Annotations = maps.Clone(o.Metadata.Annotations)
			if o.Metadata.Annotations == nil {
				o.Metadata.Annotations = map[string]string{}
			}
			o.Metadata.Annotations[object.AnnBy] = receive.LocalSecretBy(in.Program)
		}
		return o, nil
	}
	v, err := d.node.Engine().PublishSecret(name, fill)
	if err != nil {
		if errors.Is(err, object.ErrInvalid) {
			return nil, refuse(400, "bad-request", "%w", err)
		}
		if errors.Is(err, errSecretChanged) {
			return nil, refuse(409, "conflict", "%w", err)
		}
		return nil, err
	}
	return v, nil
}

// reconcileOwnSecrets keeps the recipients of this node's Secrets equal to
// the active members they select. Errors are logged once per Secret until
// they change.
func (d *Daemon) reconcileOwnSecrets() {
	e := d.node.Engine()
	st := e.State()
	self := d.node.Self()
	if st.Mesh == "" || st.Err != nil || st.Departing || st.ClockAhead || !st.Members.Active(self) {
		return
	}
	rows, err := d.node.Store().ByKind(object.KindSecret)
	if err != nil {
		return
	}
	d.secretMu.Lock()
	defer d.secretMu.Unlock()
	if d.sealErrors == nil {
		d.sealErrors = map[string]string{}
	}
	for _, row := range rows {
		if row.Signer != self || row.Tomb {
			continue
		}
		id, err := object.ParseKey(row.Key)
		if err != nil {
			continue
		}
		v, err := d.sealSecret(id.Name, nil)
		msg := ""
		if err != nil {
			msg = err.Error()
		}
		if msg != d.sealErrors[id.Name] {
			if msg != "" {
				d.log.Warn("reseal secret", "secret", id.Name, "err", msg)
			}
			d.sealErrors[id.Name] = msg
		}
		if v != nil {
			spec, _ := receive.ParseSecret(v)
			d.log.Info("resealed secret", "secret", id.Name, "recipients", len(spec.Recipients), "epoch", spec.Epoch)
		}
	}
}

// WriteSecret creates or changes one of this node's Secrets.
func (d *Daemon) WriteSecret(name string, in secretInput) (Change, error) {
	if err := object.ValidName(object.KindSecret, name); err != nil {
		return Change{}, refuse(400, "bad-request", "%w", err)
	}
	if d.node.Mesh() == "" {
		return Change{}, refuse(409, "conflict", "this node is in no mesh")
	}
	d.secretMu.Lock()
	v, err := d.sealSecret(name, &in)
	d.secretMu.Unlock()
	if err != nil {
		var ce *changeError
		if errors.As(err, &ce) {
			return Change{}, err
		}
		return Change{}, refuse(statusOf(err), "conflict", "%w", err)
	}
	if rerr := d.reconcile(); rerr != nil {
		d.log.Warn("reconcile", "err", rerr)
	}
	return Change{Kind: object.KindSecret, Name: name, Outcome: store.OutcomeCommitted, Digest: v.Digest.String()}, nil
}

// RevealSecret decrypts a Secret this node is a recipient of (its own, or
// one sealed to it) for the local operator.
func (d *Daemon) RevealSecret(from, name string) (*svc.SecretValue, error) {
	if from == "" {
		from = d.node.Self()
	}
	key, err := d.resolveKey(from)
	if err != nil {
		return nil, refuse(404, "no-target", "%w", err)
	}
	id := object.Identity{Kind: object.KindSecret, Scope: key, Name: name}
	row, v, err := d.node.Store().VersionBlob(id.Key(), key)
	if errors.Is(err, store.ErrNotFound) || (err == nil && row.Tomb) {
		return nil, refuse(404, "no-target", "no Secret %s from %s", name, key)
	}
	if err != nil {
		return nil, err
	}
	if v.Mesh != d.node.Mesh() {
		return nil, refuse(409, "conflict", "the Secret belongs to another mesh")
	}
	values, spec, err := d.openSecret(v)
	if err != nil {
		return nil, refuse(403, "not-recipient", "this node cannot open the Secret: %w", err)
	}
	return &svc.SecretValue{Name: name, From: key, Epoch: spec.Epoch, Data: values}, nil
}

// secretRequest is the body of POST /v1/control/secrets. Nodes, To and
// Endorsed together make the `nodes` selectors (keys, member names resolved
// to keys, endorsed claims); all empty keeps the current ones. Programs nil
// keeps the current list. Data nil keeps the current values; any Data is a
// new epoch with a fresh data key.
type secretRequest struct {
	Name     string            `json:"name"`
	Nodes    json.RawMessage   `json:"nodes"`
	To       []string          `json:"to"`
	Endorsed []string          `json:"endorsed"`
	Programs *[]string         `json:"programs"`
	Data     map[string][]byte `json:"data"`
}

// Validate checks sizes; the Secret's own rules are checked when it is
// signed.
func (r *secretRequest) Validate() error {
	if r.Name == "" || len(r.Name) > maxNameLen {
		return errors.New("name is required")
	}
	if len(r.To) > 256 || len(r.Endorsed) > 256 {
		return errors.New("at most 256 to and endorsed entries")
	}
	for _, s := range append(slices.Clone(r.To), r.Endorsed...) {
		if s == "" || len(s) > 324 {
			return errors.New("empty or long to or endorsed entry")
		}
	}
	if r.Programs != nil && len(*r.Programs) > 256 {
		return errors.New("at most 256 programs")
	}
	if len(r.Data) > object.MaxSecretValues {
		return fmt.Errorf("at most %d values", object.MaxSecretValues)
	}
	return nil
}

// revealRequest is the body of POST /v1/control/secrets/reveal: the Secret
// name and its creator (a member name or key; empty: this node).
type revealRequest struct {
	Name string `json:"name"`
	From string `json:"from"`
}

// Validate checks sizes.
func (r *revealRequest) Validate() error {
	if r.Name == "" || len(r.Name) > maxNameLen || len(r.From) > maxKeyLen {
		return errors.New("name is required; from is a member name or key")
	}
	return nil
}

// secretInput turns a request into the change to seal.
func (d *Daemon) secretInput(r secretRequest) (secretInput, error) {
	in := secretInput{Programs: r.Programs, Data: r.Data}
	if r.Programs != nil {
		if *r.Programs == nil {
			in.Programs = &[]string{}
		}
	}
	if len(r.Nodes) > 0 && string(r.Nodes) != "null" {
		if err := json.Unmarshal(r.Nodes, &in.Nodes); err != nil {
			return in, fmt.Errorf("nodes: %w", err)
		}
	}
	if len(r.To) > 0 {
		var keys []string
		for _, t := range r.To {
			k, err := d.resolveKey(t)
			if err != nil {
				return in, err
			}
			if !slices.Contains(keys, k) {
				keys = append(keys, k)
			}
		}
		in.Nodes = append(in.Nodes, selector.NodeSelector{Keys: keys})
	}
	for _, c := range r.Endorsed {
		in.Nodes = append(in.Nodes, selector.NodeSelector{Endorsed: c})
	}
	if in.Nodes != nil {
		if err := in.Nodes.ValidateIn(selector.Restricted | selector.MeshScoped); err != nil {
			return in, fmt.Errorf("nodes: %w", err)
		}
	}
	return in, nil
}
