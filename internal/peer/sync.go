package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

const (
	pollWait     = 25 * time.Second
	pollTimeout  = 35 * time.Second
	fullInterval = 24 * time.Hour
)

type prunedBase struct {
	Digest  string   `json:"digest"`
	UID     string   `json:"uid"`
	Created hlc.Time `json:"created"`
}

type page struct {
	Epoch      string            `json:"epoch"`
	Visibility string            `json:"visibility"`
	Next       int64             `json:"next"`
	More       bool              `json:"more"`
	Objects    []json.RawMessage `json:"objects"`
	Pruned     *prunedBase       `json:"pruned,omitempty"`
	Received   int64             `json:"received"`
	Sent       int64             `json:"sent"`
}

func queryInt(q url.Values, key string, max int64) (int64, error) {
	if !q.Has(key) {
		return 0, nil
	}
	n, err := strconv.ParseInt(q.Get(key), 10, 64)
	if err != nil || n < 0 || n > max {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return n, nil
}

func (s *Session) serveObjects(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != objectsPath || r.Method != http.MethodGet {
		upgrade.WriteError(w, http.StatusNotFound, "no-target", "unknown peer endpoint")
		return
	}
	n := s.node
	received := n.engine.Now()
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		upgrade.WriteError(w, http.StatusBadRequest, "bad-request", "invalid object query")
		return
	}
	since, errSince := queryInt(query, "since", 1<<63-1)
	wait, errWait := queryInt(query, "wait", int64(pollWait/time.Second))
	key, signer, requested := query.Get("key"), query.Get("signer"), query.Get("epoch")
	if errSince != nil || errWait != nil || (key == "") != (signer == "") || len(key) > 256 || len(requested) > 128 {
		upgrade.WriteError(w, http.StatusBadRequest, "bad-request", "invalid object query")
		return
	}
	if key != "" {
		id, err := object.ParseKey(key)
		if err != nil || !object.Known(id.Kind) || object.CanonicalKey(id.Scope) != nil || object.CanonicalKey(signer) != nil {
			upgrade.WriteError(w, http.StatusBadRequest, "bad-request", "invalid refetch identity")
			return
		}
	}
	timer := time.NewTimer(time.Duration(wait) * time.Second)
	defer timer.Stop()
	exhausted := false
	for {
		inc, exportEpoch, active, changed := n.engine.Channel(s.id.key)
		if err := n.refreshPolicy(); err != nil {
			upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "policy unavailable")
			return
		}
		n.mu.Lock()
		relay, policy, policyChanged, closed := n.relay, n.policy, n.changed, s.closed || (s.id.inbound && !n.listen)
		n.mu.Unlock()
		if closed || !active || inc != s.incarnation {
			upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
			return
		}
		prefix := n.storeEpoch + "." + strconv.FormatUint(policy, 36) + "."
		caller := object.DigestOf([]byte(s.id.key)).String()
		epoch := prefix + strconv.FormatUint(inc, 36) + "." + strconv.FormatUint(exportEpoch, 36) + "." + caller[len("sha256:"):len("sha256:")+24]
		pagingSince := since
		if requested != epoch {
			pagingSince = 0
		}
		p, gotInc, gotEpoch, err := n.engine.Export(s.id.key, relay, pagingSince, inc, exportEpoch, key, signer)
		if err != nil || gotInc != inc {
			status := http.StatusServiceUnavailable
			if errors.Is(err, receive.ErrNotMember) || gotInc != inc {
				status = http.StatusForbidden
			}
			upgrade.WriteError(w, status, "not-available", "object export unavailable")
			return
		}
		if gotEpoch != exportEpoch {
			continue
		}
		select {
		case <-policyChanged:
			continue
		default:
		}
		if requested != epoch || key != "" || exhausted || wait == 0 || p.Next > pagingSince || len(p.Objects) != 0 || p.More {
			vis := "local-and-caller"
			if relay {
				vis = "mesh"
			}
			answer := page{Epoch: epoch, Visibility: vis, Next: p.Next, More: p.More,
				Objects: make([]json.RawMessage, 0, len(p.Objects)), Received: received.UnixNano()}
			if p.Pruned != nil {
				created, err := hlc.Parse(p.Pruned.Created)
				if err != nil {
					upgrade.WriteError(w, http.StatusInternalServerError, "internal", "could not encode a prune marker")
					return
				}
				answer.Pruned = &prunedBase{p.Pruned.Digest, p.Pruned.UID, created}
			}
			for _, env := range p.Objects {
				b, err := json.Marshal(env)
				if err != nil {
					upgrade.WriteError(w, http.StatusInternalServerError, "internal", "could not encode an envelope")
					return
				}
				answer.Objects = append(answer.Objects, b)
			}
			answer.Sent = n.engine.Now().UnixNano()
			_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(10 * time.Second))
			upgrade.WriteJSON(w, http.StatusOK, answer)
			return
		}
		select {
		case <-s.ctx.Done():
			return
		case <-r.Context().Done():
			return
		case <-timer.C:
			exhausted = true
		case <-changed:
		case <-policyChanged:
		}
	}
}

func (n *Node) fetch(ctx context.Context, hc *http.Client, q url.Values, clockKey string) (page, error) {
	var p page
	start := n.engine.Now()
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://warren"+objectsPath+"?"+q.Encode(), nil)
	if err != nil {
		return p, err
	}
	resp, err := hc.Do(req)
	end := n.engine.Now()
	elapsed := time.Since(started)
	if err != nil {
		return p, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return p, upgrade.ReadError(resp)
	}
	if err := readJSON(resp.Body, receive.PageBytes, &p); err != nil {
		return p, err
	}
	if p.Epoch == "" || len(p.Epoch) > 128 || p.Next < 0 || p.Objects == nil || len(p.Objects) > receive.PageObjects ||
		(p.Visibility != "mesh" && p.Visibility != "local-and-caller") {
		return p, errors.New("peer: invalid object page")
	}
	key := q.Get("key")
	if (key != "" && p.More) || (p.Pruned != nil && (key == "" || len(p.Objects) != 0)) {
		return p, errors.New("peer: invalid refetch page")
	}
	if clockKey != "" {
		if err := n.measure(clockKey, start, end, elapsed, p); err != nil {
			return p, err
		}
	}
	return p, nil
}

func (n *Node) measure(peer string, start, end time.Time, elapsed time.Duration, p page) error {
	serverStart, serverEnd := time.Unix(0, p.Received), time.Unix(0, p.Sent)
	work := serverEnd.Sub(serverStart)
	if p.Received <= 0 || work < 0 || work > elapsed+time.Second {
		return nil
	}
	offset := serverStart.Sub(start)/2 + serverEnd.Sub(end)/2
	return n.engine.Store().SavePeerClock(peer, store.PeerClock{Offset: offset, RTT: max(0, elapsed-work), Seen: end})
}

func (s *Session) sync(client *http.Client) error {
	n := s.node
	db := n.engine.Store()
	saved, err := db.SyncProgress(s.id.key)
	if err != nil {
		return err
	}
	epoch, since := saved.Epoch, saved.Cursor
	// Resume the saved cursor unless a daily pass is due or a durable
	// resync request arrived since this peer's last full pass.
	lastFull, resync, err := db.FullSyncProgress(s.id.key)
	if err != nil {
		return err
	}
	if err := n.engine.CompleteRefill(resync); err != nil {
		return err
	}
	remaining := time.Duration(0)
	if !lastFull.IsZero() {
		remaining = max(0, fullInterval-max(0, n.engine.Now().Sub(lastFull)))
	}
	nextFull := n.engine.Elapsed() + remaining
	full := false
	for s.ctx.Err() == nil {
		requestedResync := n.engine.State().Resync
		if !full && (n.engine.Elapsed() >= nextFull || requestedResync != resync) {
			full = true
			resync = requestedResync
			since = 0
		}
		wait := "25"
		if full {
			wait = "0"
		}
		q := url.Values{"since": {strconv.FormatInt(since, 10)}, "epoch": {epoch}, "wait": {wait}}
		p, err := n.fetch(s.ctx, client, q, s.id.key)
		if err != nil {
			return err
		}
		base := since
		if p.Epoch != epoch {
			base = 0
			full = true
		}
		if p.Next < base || (p.More && p.Next == base) || (p.Next == base && len(p.Objects) != 0) {
			return errors.New("peer: object page does not follow its cursor")
		}
		if err := n.consume(p.Objects); err != nil {
			if errors.Is(err, receive.ErrSuspended) || errors.Is(err, store.ErrLimit) {
				if !waitFor(s.ctx, time.Second) {
					return s.ctx.Err()
				}
				continue
			}
			return err
		}
		if err := db.SaveSyncProgress(s.id.key, store.SyncProgress{Epoch: p.Epoch, Cursor: p.Next}); err != nil {
			return err
		}
		unchanged := p.Next == since && p.Epoch == epoch
		epoch, since = p.Epoch, p.Next
		if full && !p.More {
			full = false
			nextFull = n.engine.Elapsed() + fullInterval
			if err := db.SaveFullSync(s.id.key, n.engine.Now(), resync); err != nil {
				return err
			}
			if err := n.engine.CompleteRefill(resync); err != nil {
				return err
			}
		}
		if unchanged && !p.More && !waitFor(s.ctx, 100*time.Millisecond) {
			return s.ctx.Err()
		}
	}
	return s.ctx.Err()
}

func waitFor(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (n *Node) consume(raw []json.RawMessage) error {
	return n.engine.ReceivePage(raw)
}

// Refetch applies an exact identity/signer lookup through the receive
// pipeline. A targeted lookup does not checkpoint the sequential scan.
func (n *Node) Refetch(ctx context.Context, peer, key, signer string) error {
	if strings.TrimSpace(key) == "" || object.CanonicalKey(signer) != nil {
		return errors.New("peer: refetch requires an identity and its signer")
	}
	client, err := n.pairedClient(ctx, peer)
	if err != nil {
		return err
	}
	p, err := n.fetch(ctx, client, url.Values{"key": {key}, "signer": {signer}}, peer)
	if err != nil {
		return err
	}
	return n.consume(p.Objects)
}
