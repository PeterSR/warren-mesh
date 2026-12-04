package daemon

import (
	"bytes"
	"encoding/json"
	"slices"
)

// linkMismatchNote is what a node shows for a Link whose config is not the
// one its sponsor has under the same name.
const linkMismatchNote = "link shared section differs from the sponsor's Link of the same name; every node of a mesh should carry the same shared section"

// checkLinkConfigs compares the shared section of each of this node's Links
// with that of the Link of the same name that the node it joined through has
// committed (Link is node scoped, so nothing carries it to a joiner); the
// per-node config is not compared. A difference is logged
// once at Warn and shown on the link in the status until it is gone.
func (d *Daemon) checkLinkConfigs() {
	notes := map[string]string{}
	if sponsors := d.node.JoinSponsors(); len(sponsors) > 0 && d.node.Mesh() != "" {
		own, err := d.Objects("Link", "", "")
		if err != nil {
			return
		}
		for _, o := range own {
			for _, key := range sponsors {
				theirs, err := d.Objects("Link", o.Object.Metadata.Name, key)
				if err != nil || len(theirs) == 0 {
					continue
				}
				if !sameLinkConfig(linkSharedOf(o), linkSharedOf(theirs[0])) {
					notes[o.Object.Metadata.Name] = linkMismatchNote
				}
				break
			}
		}
	}
	d.noteMu.Lock()
	defer d.noteMu.Unlock()
	for name, note := range notes {
		if d.linkNotes[name] != note {
			d.log.Warn("link shared section differs from the sponsor's", "link", name,
				"hint", "give every node of the mesh the same --link-shared")
		}
	}
	d.linkNotes = notes
}

func (d *Daemon) linkNote(name string) string {
	d.noteMu.Lock()
	defer d.noteMu.Unlock()
	return d.linkNotes[name]
}

func linkSharedOf(v ObjectView) json.RawMessage {
	var spec struct{ Shared json.RawMessage }
	_ = json.Unmarshal(v.Object.Spec, &spec)
	return spec.Shared
}

// sameLinkConfig compares two sections as JSON values, so formatting, key
// order and an absent config versus null or an empty object do not count.
func sameLinkConfig(a, b json.RawMessage) bool {
	norm := func(raw json.RawMessage) []byte {
		var v map[string]any
		if len(bytes.TrimSpace(raw)) == 0 || json.Unmarshal(raw, &v) != nil || len(v) == 0 {
			return []byte("{}")
		}
		out, _ := json.Marshal(v)
		return out
	}
	return slices.Equal(norm(a), norm(b))
}
