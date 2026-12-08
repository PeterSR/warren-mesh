package daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Manifest is an object as an operator writes it: no scope beyond the target
// node, and none of the fields Warren computes (created, uid, owners).
type Manifest struct {
	APIVersion string           `json:"apiVersion"`
	Kind       string           `json:"kind"`
	Metadata   ManifestMetadata `json:"metadata"`
	Spec       json.RawMessage  `json:"spec"`
}

// ManifestMetadata is the part of the metadata an operator may write.
type ManifestMetadata struct {
	Name        string            `json:"name"`
	Scope       string            `json:"scope"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
}

// Limits of manifests in control API bodies.
const (
	maxApplyObjects = 256
	maxNameLen      = object.MaxMeshScopedName
	maxKindLen      = 32
	maxKeyLen       = 64
	maxDurString    = 32
	maxCodeLen      = 4096
)

// Object turns the manifest into the object to sign for scope. Only
// node-scoped kinds are applied to a node.
func (m *Manifest) Object(scope string) (object.Object, error) {
	group, ok := object.Group(m.Kind)
	if !ok {
		return object.Object{}, fmt.Errorf("unknown kind %q", m.Kind)
	}
	if !object.NodeScoped(m.Kind) && m.Kind != object.KindServiceName && m.Kind != object.KindDistribution && m.Kind != object.KindRollout {
		return object.Object{}, fmt.Errorf("%s is not a kind apply takes; apply takes Program, ExternalProgram, Service, Child, Link, Admission, Supervisor, StoreAccess, Node, NodePolicy, ServiceName, Distribution and Rollout", m.Kind)
	}
	if m.APIVersion != "" && m.APIVersion != group {
		return object.Object{}, fmt.Errorf("%s belongs to apiVersion %s, not %q", m.Kind, group, m.APIVersion)
	}
	if m.Metadata.Scope != "" && m.Metadata.Scope != scope {
		return object.Object{}, fmt.Errorf("%s/%s has scope %s, the target is %s", m.Kind, m.Metadata.Name, m.Metadata.Scope, scope)
	}
	if err := object.ValidName(m.Kind, m.Metadata.Name); err != nil {
		return object.Object{}, err
	}
	for k := range m.Metadata.Annotations {
		if strings.HasPrefix(k, object.AnnPrefix) && k != object.AnnGuard {
			return object.Object{}, fmt.Errorf("annotation %q is reserved for Warren", k)
		}
	}
	spec := m.Spec
	if len(bytes.TrimSpace(spec)) == 0 || string(bytes.TrimSpace(spec)) == "null" {
		spec = json.RawMessage("{}")
	}
	return object.Object{APIVersion: group, Kind: m.Kind, Spec: spec,
		Metadata: object.Metadata{Name: m.Metadata.Name, Scope: scope, Labels: m.Metadata.Labels, Annotations: m.Metadata.Annotations}}, nil
}

// placeholderMesh stands in for the mesh id when a manifest is checked
// without being stored.
var placeholderMesh = strings.Repeat("a", 32)

// checkObject validates o as this node would sign it, without storing
// anything: structure, names, selectors and unknown spec fields.
func (d *Daemon) checkObject(o object.Object) error {
	now := hlc.Time{Wall: 1}
	o.Metadata.Created = now
	o.Metadata.UID = object.UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, now)
	if _, err := object.Sign(d.node.Key(), object.Payload{Object: o, Seq: 1, HLC: now, Mesh: placeholderMesh}); err != nil {
		return err
	}
	return object.UnknownFields(&o)
}

func sortObjects(objs []object.Object) {
	slices.SortStableFunc(objs, func(a, b object.Object) int {
		if c := object.ApplyRank(a.Kind) - object.ApplyRank(b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Metadata.Name, b.Metadata.Name)
	})
}

// Staged objects. A node needs its link, and so the link's Program and Link
// objects, before it can join a mesh, but an object is signed for a mesh.
// Until the node is a member, applied objects are kept unsigned in the
// store's meta (journaled like everything else), drive the reconciler as
// committed ones would, and are committed as this node's first generations
// right after init or join.
const stagedPrefix = "staged:"

func stagedKey(kind, name string) string { return stagedPrefix + kind + "/" + name }

// staged returns the objects staged by this node's operator. It is a read
// path: it changes nothing, and a row it cannot judge (the store failed) is
// kept and reported as an error, never dropped.
func (d *Daemon) staged() ([]object.Object, error) {
	out, _, err := d.stagedRows()
	return out, err
}

// hasStagedRows reports whether any staged row exists, live or stale.
func (d *Daemon) hasStagedRows() (bool, error) {
	rows, err := d.node.Store().MetaByPrefix(stagedPrefix)
	return len(rows) > 0, err
}

// stagedRows is staged plus the rows that are older than something committed
// since (stale). Only the write path (flushStaged) unstages those.
func (d *Daemon) stagedRows() (out, stale []object.Object, err error) {
	rows, err := d.node.Store().MetaByPrefix(stagedPrefix)
	if err != nil {
		return nil, nil, err
	}
	bases, err := d.node.Store().MetaByPrefix(stagedBasePrefix)
	if err != nil {
		return nil, nil, err
	}
	for key, raw := range rows {
		var o object.Object
		if err := json.Unmarshal([]byte(raw), &o); err != nil {
			// One unreadable row must not stop the others: it is skipped,
			// kept for the operator to see, and said once per distinct fault.
			if prev, _ := d.stagedBad.Swap(key, err.Error()); prev != err.Error() {
				d.log.Warn("staged row is unreadable and skipped", "row", key, "err", err)
			}
			continue
		}
		d.stagedBad.Delete(key)
		if base, ok := bases[key]; ok && d.node.Mesh() != "" {
			cur, err := d.committedDigest(o.Kind, o.Metadata.Name)
			if err != nil {
				return nil, nil, fmt.Errorf("staged object %s/%s: %w", o.Kind, o.Metadata.Name, err)
			}
			if base != cur {
				// Something newer was committed since: flushStaged drops the row.
				stale = append(stale, o)
				continue
			}
		}
		o.Metadata.Scope = d.node.Self()
		out = append(out, o)
	}
	sortObjects(out)
	return out, stale, nil
}

// stage records o as the staged row of its identity. The caller holds
// changeMu.
func (d *Daemon) stage(o object.Object, deleted bool) error {
	value, base := "", ""
	if !deleted {
		b, err := json.Marshal(o)
		if err != nil {
			return err
		}
		value = string(b)
		if base, err = d.committedDigest(o.Kind, o.Metadata.Name); err != nil {
			return err
		}
	}
	_, err := d.node.Store().Commit(&store.Mutation{Meta: map[string]string{
		stagedKey(o.Kind, o.Metadata.Name): value, stagedBaseKey(o.Kind, o.Metadata.Name): base}})
	return err
}

// A staged row remembers the digest this node had committed for its identity
// when it was staged ("none" if nothing). Once a different version is
// committed (a request from another member, say) the row is older than it and
// is dropped instead of overriding it.
const stagedBasePrefix = "stagedbase:"

func stagedBaseKey(kind, name string) string { return stagedBasePrefix + kind + "/" + name }

// committedDigest is "none" only when the store says nothing is committed;
// any other store error is returned, never read as "none".
func (d *Daemon) committedDigest(kind, name string) (string, error) {
	id := object.Identity{Kind: kind, Scope: d.node.Self(), Name: name}
	read := d.node.Store().Committed
	if f := d.committedRow.Load(); f != nil {
		read = *f
	}
	row, err := read(id.Key())
	if errors.Is(err, store.ErrNotFound) {
		return "none", nil
	}
	if err != nil {
		return "", err
	}
	return row.Digest, nil
}

// unstage drops the staged row of an identity this node just committed or
// deleted in a mesh, so a leftover cannot shadow the committed version or
// come back at the next flush. The caller holds changeMu.
func (d *Daemon) unstage(kind, name string) error {
	rows, err := d.node.Store().MetaByPrefix(stagedKey(kind, name))
	if err != nil {
		return err
	}
	if _, ok := rows[""]; !ok {
		return nil
	}
	_, err = d.node.Store().Commit(&store.Mutation{Meta: map[string]string{stagedKey(kind, name): "", stagedBaseKey(kind, name): ""}})
	return err
}

// isUnreadableStaged reports whether the identity has a staged row that
// cannot be read, which no other command can see: it only waits to be dropped
// by the operator (`warren delete Kind/name`, see dropStaged).
func (d *Daemon) isUnreadableStaged(kind, name string) (bool, error) {
	rows, err := d.node.Store().MetaByPrefix(stagedKey(kind, name))
	if err != nil {
		return false, err
	}
	raw, ok := rows[""]
	if !ok || strings.TrimSpace(raw) == "" {
		return false, nil
	}
	var o object.Object
	return json.Unmarshal([]byte(raw), &o) != nil, nil
}

// dropStaged removes an identity's staged row. The caller holds changeMu.
func (d *Daemon) dropStaged(kind, name string) error {
	if err := d.unstage(kind, name); err != nil {
		return err
	}
	d.stagedBad.Delete(kind + "/" + name)
	d.log.Info("dropped an unreadable staged row", "object", kind+"/"+name)
	return nil
}

// flushStaged commits the staged objects once this node is a member. Each is
// removed from the staging area only after its commit, so a crash in between
// repeats a commit and loses nothing.
func (d *Daemon) flushStaged() error {
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	if d.node.Mesh() == "" {
		return nil
	}
	objs, stale, err := d.stagedRows()
	if err != nil {
		return err
	}
	for _, o := range stale {
		if err := d.unstage(o.Kind, o.Metadata.Name); err != nil {
			return err
		}
		d.log.Info("dropped a staged row that is already committed or superseded by a newer commit", "object", o.Kind+"/"+o.Metadata.Name)
	}
	for _, o := range objs {
		id := o.Kind + "/" + o.Metadata.Name
		if _, err := d.node.Engine().Publish(o, false); err != nil {
			// One refused object must not hold up the others. It stays
			// staged and is tried again; say so once per distinct failure.
			if d.flushFailed[id] != err.Error() {
				d.flushFailed[id] = err.Error()
				d.log.Warn("commit staged object", "object", id, "err", err)
			}
			continue
		}
		delete(d.flushFailed, id)
		if err := d.unstage(o.Kind, o.Metadata.Name); err != nil {
			return err
		}
	}
	return nil
}

// current is the object set the node should make true: its committed, live
// objects, plus the staged ones that are not committed yet (a staged object
// wins over a committed one of the same identity). Right after init or join
// the staged objects are still being committed one by one, and the node must
// not tear down what they stand for in between. The second result says which
// identities this node's own operator applied (see locallyApplied); anything
// not in it is remote. The fingerprint changes whenever the set does.
func (d *Daemon) current() (objs []object.Object, local map[string]bool, fingerprint string, err error) {
	h := sha256.New()
	byID := map[string]object.Object{}
	local = map[string]bool{}
	self := d.node.Self()
	// Staged first: flushStaged commits an object before it unstages it, so
	// reading in this order cannot miss an object that is moving between the
	// two.
	staged, err := d.staged()
	if err != nil {
		return nil, nil, "", err
	}
	if d.node.Mesh() != "" {
		rows, err := d.node.Store().ListCommittedBlobs()
		if err != nil {
			return nil, nil, "", err
		}
		for _, row := range rows {
			h.Write([]byte(row.Key + " " + row.Digest + "\n"))
			v := row.Version
			if !v.Deleted {
				id := v.Object.Identity().Key()
				byID[id] = v.Object
				local[id] = locallyApplied(v, self)
			}
		}
	}
	if len(staged) > 0 {
		h.Write([]byte("staged\n"))
	}
	for _, o := range staged {
		b, _ := json.Marshal(o)
		h.Write(b)
		h.Write([]byte{0})
		byID[o.Identity().Key()] = o
		local[o.Identity().Key()] = true // staged by this node's operator
	}
	for _, o := range byID {
		objs = append(objs, o)
	}
	sortObjects(objs)
	return objs, local, hex.EncodeToString(h.Sum(nil)), nil
}

// committed returns this node's committed, live version of an identity.
func (d *Daemon) committed(kind, name string) (*object.Version, error) {
	id := object.Identity{Kind: kind, Scope: d.node.Self(), Name: name}
	_, v, err := d.node.Store().CommittedBlob(id.Key())
	if err != nil {
		return nil, err
	}
	if v.Deleted {
		return nil, store.ErrNotFound
	}
	return v, nil
}

// locallyApplied is the positive rule for "this node's operator applied it":
// the committed version is signed by this node and carries no sign of coming
// from a request of another member (warren/by of another key, warren/request)
// or from a bundle. Anything else is treated as remote.
func locallyApplied(v *object.Version, self string) bool {
	if v.Signer != self {
		return false
	}
	a := v.Object.Metadata.Annotations
	if by, ok := a[object.AnnBy]; ok && by != self {
		return false
	}
	_, req := a[object.AnnRequest]
	_, bundle := a[object.AnnBundle]
	return !req && !bundle
}

// checkLocalScript refuses a Program whose absolute path is a script on this
// node. A path that is not there or not readable is left alone: it may exist
// only on the node that runs the Program, which checks again before it starts.
func checkLocalScript(o object.Object) error {
	if o.Kind != object.KindProgram {
		return nil
	}
	var s struct {
		Path string `json:"path"`
	}
	if json.Unmarshal(o.Spec, &s) != nil || !filepath.IsAbs(s.Path) {
		return nil
	}
	return fsutil.CheckNotScript(s.Path)
}
