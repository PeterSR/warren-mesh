package svc

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Peer protocol: other nodes may run another version, so the answers carry
// fields a reader may not know and the request has only query parameters;
// the reader in pull ignores unknown fields on purpose (docs/openapi/peer.yaml).
//
// peerHandler serves this node's service list to member fp:
// GET /v1/peer/services?since=&wait=. It answers at once when the version
// differs from since (so a restarted node is noticed), else holds.
func (r *Registry) peerHandler(fp string) *upgrade.Mux {
	mux := upgrade.NewMux()
	mux.HandleFunc("GET /v1/peer/services", func(w http.ResponseWriter, req *http.Request) {
		since, _ := strconv.ParseUint(req.URL.Query().Get("since"), 10, 64)
		wait, _ := strconv.Atoi(req.URL.Query().Get("wait"))
		deadline := time.NewTimer(min(time.Duration(wait)*time.Second, maxWatch))
		defer deadline.Stop()
		for {
			r.mu.Lock()
			ver, ch := r.localVer, r.localChanged
			var list []peerEntry
			if ver != since || wait <= 0 {
				list = r.localEntries()
			}
			r.mu.Unlock()
			if list != nil || ver != since || wait <= 0 {
				if list == nil {
					list = []peerEntry{}
				}
				upgrade.WriteJSON(w, 200, map[string]any{"version": ver, "services": list})
				return
			}
			select {
			case <-ch:
			case <-deadline.C:
				r.mu.Lock()
				list = r.localEntries()
				r.mu.Unlock()
				upgrade.WriteJSON(w, 200, map[string]any{"version": ver, "services": list})
				return
			case <-req.Context().Done():
				return
			case <-r.ctx.Done():
				return
			}
		}
	})
	return mux
}

// scanPeers starts a directory long poll for every member with a channel up.
func (r *Registry) scanPeers() {
	r.mu.Lock()
	changedName := r.lastSelf != r.node.Name()
	if changedName {
		r.lastSelf = r.node.Name()
		r.bump(false)
	}
	r.mu.Unlock()
	for _, fp := range r.node.PeersUp() {
		r.mu.Lock()
		if r.pulling[fp] || r.closed {
			r.mu.Unlock()
			continue
		}
		r.pulling[fp] = true
		r.mu.Unlock()
		go r.pull(fp)
	}
}

// pull long-polls member fp's services until its channel breaks, then drops
// what it listed. The host name in the URL must be the one every request on
// a peer session uses: the session is one connection, and the transport
// keeps one per host.
func (r *Registry) pull(fp string) {
	defer func() {
		r.mu.Lock()
		delete(r.pulling, fp)
		if _, ok := r.remote[fp]; ok {
			delete(r.remote, fp)
			r.bump(false)
		}
		r.mu.Unlock()
	}()
	hc := r.node.PeerClient(fp)
	if hc == nil {
		return
	}
	var since uint64
	pace := r.pollMin
	for r.ctx.Err() == nil {
		start := time.Now()
		ctx, cancel := context.WithTimeout(r.ctx, 45*time.Second)
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://warren/v1/peer/services?since="+strconv.FormatUint(since, 10)+"&wait="+strconv.Itoa(int((r.pollWait+time.Second-1)/time.Second)), nil)
		resp, err := hc.Do(req)
		if err != nil {
			cancel()
			return
		}
		var body struct {
			Version  uint64      `json:"version"`
			Services []peerEntry `json:"services"`
		}
		err = json.NewDecoder(http.MaxBytesReader(nil, resp.Body, 4<<20)).Decode(&body)
		resp.Body.Close()
		cancel()
		if err != nil || resp.StatusCode != 200 {
			return
		}
		seen := map[string]bool{}
		body.Services = slices.DeleteFunc(body.Services, func(entry peerEntry) bool {
			s := Spec{ID: entry.Name, Labels: entry.Labels, Annotations: entry.Annotations, Protocols: entry.Protocols}
			id := targetID(entry.Name, entry.Child)
			if (entry.Child != "" && !validChild(entry.Child)) || seen[id] || s.Validate() != nil {
				return true
			}
			seen[id] = true
			return false
		})
		versionChanged := body.Version != since
		since = body.Version
		r.mu.Lock()
		old, had := r.remote[fp]
		changed := !had || !reflect.DeepEqual(old.services, body.Services)
		if changed {
			r.remote[fp] = &remoteDir{services: body.Services}
			r.bump(false)
		}
		r.mu.Unlock()
		if r.node.PeerClient(fp) != hc {
			return // the channel was replaced: start over on the new one
		}
		// Pace the polls (see dirPollMin).
		elapsed := time.Since(start)
		// A version bump with the same list (the member's own instance
		// rolled over) is a change too, not a quiet answer to back off from.
		if changed || versionChanged || elapsed >= r.pollWait/2 {
			pace = r.pollMin
		} else {
			pace = min(2*pace, r.pollMax)
		}
		if wait := pace - elapsed; wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-r.ctx.Done():
				t.Stop()
				return
			}
		}
	}
}
