package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

func (d *Daemon) childCurrent(name, uid, spec string) bool {
	v, err := d.committed(object.KindChild, name)
	return err == nil && v.Object.Metadata.UID == uid && string(v.Object.Spec) == spec
}

func (d *Daemon) childSpec(o object.Object) (svc.ChildSpec, error) {
	var spec struct {
		Reach    selector.PeerRules
		Services []struct {
			Name      string
			Protocols []string
			Allow     selector.PeerRules
			Inbound   string
		}
	}
	out := svc.ChildSpec{Name: o.Metadata.Name, UID: o.Metadata.UID, Revision: string(o.Spec)}
	if err := json.Unmarshal(o.Spec, &spec); err != nil {
		return out, err
	}
	out.Reach = spec.Reach
	for _, s := range spec.Services {
		path := filepath.Join(d.cfg.RuntimeDir, "children", out.Name, "serve", s.Name+".sock")
		entry := svc.Spec{ID: s.Name, Allow: s.Allow, Protocols: s.Protocols}
		if s.Inbound == svc.InboundRaw {
			entry.Inbound, entry.Listen = svc.InboundRaw, path
		}
		if err := entry.Validate(); err != nil {
			return out, err
		}
		if len(path) > platform.MaxSunPath {
			return out, fmt.Errorf("child socket path %s exceeds %d bytes", path, platform.MaxSunPath)
		}
		out.Services = append(out.Services, entry)
	}
	return out, nil
}

func (d *Daemon) reconcileChildren(objs []object.Object) error {
	wanted := map[string]object.Object{}
	for _, o := range objs {
		if o.Kind == object.KindChild && o.Metadata.UID != "" {
			wanted[o.Metadata.Name] = o
		}
	}
	var errs []error
	// A prior daemon may have stopped before detaching a deleted Child.
	if !d.prunedChildren {
		root := filepath.Join(d.cfg.RuntimeDir, "children")
		if err := fsutil.CheckPrivateDir(root); err != nil && !os.IsNotExist(err) {
			return err
		}
		paths, err := os.ReadDir(root)
		if err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
		for _, path := range paths {
			name := path.Name()
			if object.IsDNSLabel(name) && len(name) <= object.MaxNodeScopedName && wanted[name].Kind == "" {
				d.run.children[name] = ""
			}
		}
		d.svc.PruneRetired()
		d.prunedChildren = true
	}
	for name := range d.run.children {
		if _, ok := wanted[name]; !ok {
			if err := d.svc.RemoveChild(name); err != nil {
				errs = append(errs, err)
				continue
			}
			delete(d.run.children, name)
		}
	}
	for name, o := range wanted {
		fingerprint := o.Metadata.UID + string(o.Spec)
		if d.run.children[name] == fingerprint {
			continue
		}
		spec, err := d.childSpec(o)
		if err == nil {
			err = d.svc.AddChild(spec)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("in Child/%s: %w", name, err))
			continue
		}
		d.run.children[name] = fingerprint
	}
	return errors.Join(errs...)
}
