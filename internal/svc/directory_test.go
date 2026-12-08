package svc

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// pollMesh is a node with one member whose directory answers come from
// answer, at once, however long the poll asks to be held.
type pollMesh struct {
	Mesh
	mu    sync.Mutex
	times []time.Time
	hc    *http.Client
}

func (m *pollMesh) SetStreamHandler(peer.StreamHandler)      {}
func (m *pollMesh) SetPeerHandler(func(string) http.Handler) {}
func (m *pollMesh) PeerClient(string) *http.Client           { return m.hc }

func (m *pollMesh) polls() []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Time(nil), m.times...)
}

type pollTransport func(*http.Request) (*http.Response, error)

func (f pollTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newPollMesh(answer func(n int) string) *pollMesh {
	m := &pollMesh{}
	m.hc = &http.Client{Transport: pollTransport(func(*http.Request) (*http.Response, error) {
		m.mu.Lock()
		m.times = append(m.times, time.Now())
		n := len(m.times)
		m.mu.Unlock()
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(answer(n)))}, nil
	})}
	return m
}

// A member that answers every directory poll at once is polled at most once
// per pollMin, and less often while its answers change nothing.
func TestDirectoryPollIsPaced(t *testing.T) {
	for name, tc := range map[string]struct {
		answer func(n int) string
		// gaps are the least time between poll i and poll i+1.
		gaps []time.Duration
	}{
		"a list that always changes": {
			answer: func(n int) string {
				return fmt.Sprintf(`{"version":%d,"services":[{"name":"s%d","protocols":["p/1"]}]}`, n, n)
			},
			gaps: []time.Duration{50, 50, 50, 50},
		},
		"answers that change nothing": {
			answer: func(int) string { return `{"version":1,"services":[]}` },
			gaps:   []time.Duration{50, 100, 200, 400},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newPollMesh(tc.answer)
			r := New(Config{Node: m, RuntimeDir: t.TempDir(), Log: quietLog()})
			r.pollMin, r.pollMax = 50*time.Millisecond, 400*time.Millisecond
			done := make(chan struct{})
			go func() { defer close(done); r.pull("member") }()
			testwait.For(t, "the polls", func() bool { return len(m.polls()) > len(tc.gaps) })
			r.Close()
			testwait.Closed(t, done, "the poll loop to stop")
			times := m.polls()
			for i, gap := range tc.gaps {
				// The loop paces from just before it sends a poll, the fake
				// stamps the poll a moment later inside the transport, and
				// that moment varies under load. Unpaced polls come
				// microseconds apart, so three quarters of the pace still
				// tells the two apart.
				want := gap * time.Millisecond * 3 / 4
				if d := times[i+1].Sub(times[i]); d < want {
					t.Errorf("poll %d came %v after the one before, want at least %v", i+2, d, want)
				}
			}
		})
	}
}

// A member that holds each poll about as long as asked, as an idle honest
// member does, is polled again at once: only early answers back off.
func TestHeldDirectoryPollIsNotPaced(t *testing.T) {
	const hold = 300 * time.Millisecond
	m := &pollMesh{}
	var ends []time.Time
	m.hc = &http.Client{Transport: pollTransport(func(*http.Request) (*http.Response, error) {
		m.mu.Lock()
		m.times = append(m.times, time.Now())
		m.mu.Unlock()
		time.Sleep(hold) // testwait:ok the member holds the poll, which the test measures
		m.mu.Lock()
		ends = append(ends, time.Now())
		m.mu.Unlock()
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"version":1,"services":[]}`))}, nil
	})}
	r := New(Config{Node: m, RuntimeDir: t.TempDir(), Log: quietLog()})
	// The first answer is a change; after that the backoff would double
	// the pace from 50 ms to 1.6 s by the seventh poll.
	r.pollMin, r.pollMax, r.pollWait = 50*time.Millisecond, 2*time.Second, 400*time.Millisecond
	done := make(chan struct{})
	go func() { defer close(done); r.pull("member") }()
	testwait.For(t, "the polls", func() bool { return len(m.polls()) >= 7 })
	r.Close()
	testwait.Closed(t, done, "the poll loop to stop")
	times := m.polls()
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := 0; i+1 < 7; i++ {
		// The backoff would wait 500 ms after the fifth poll and 1.3 s
		// after the sixth; a held poll is followed by the next at once.
		if d := times[i+1].Sub(ends[i]); d > 250*time.Millisecond {
			t.Errorf("poll %d came %v after the one before was answered", i+2, d)
		}
	}
}

// An early answer whose version moved but whose list did not (the member's
// own instance rolled over) is a change: the pace stays at the minimum.
func TestDirectoryVersionBumpIsNotQuiet(t *testing.T) {
	m := newPollMesh(func(n int) string { return fmt.Sprintf(`{"version":%d,"services":[]}`, n) })
	r := New(Config{Node: m, RuntimeDir: t.TempDir(), Log: quietLog()})
	r.pollMin, r.pollMax = 20*time.Millisecond, 2*time.Second
	done := make(chan struct{})
	go func() { defer close(done); r.pull("member") }()
	testwait.For(t, "the polls", func() bool { return len(m.polls()) >= 8 })
	r.Close()
	testwait.Closed(t, done, "the poll loop to stop")
	times := m.polls()
	// Seven waits at the minimum take about 140 ms; doubling each time
	// would take 2.5 s.
	if d := times[7].Sub(times[0]); d > 1200*time.Millisecond {
		t.Fatalf("eight polls took %v, the pace backed off", d)
	}
}
