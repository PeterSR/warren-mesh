// Package tslink is the Tailscale plugin of Warren: a link (routes are the
// tailnet peers carrying a tag; bytes move over TCP between tailnet
// addresses) and an admission plugin (a route's tailnet machine name and tag
// vouch for a claimed node name).
package tslink

import (
	"context"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-tailscale/internal/tailscale"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
)

// Config is the plugin's settings.
type Config struct {
	Tag     string // tailnet tag peers must carry
	Port    int    // TCP port peers listen on
	Socket  string // tailscaled socket
	Dir     string // component directory, holds link.sock and admission.sock
	Version string // software version

	Log          *slog.Logger
	PollInterval time.Duration // tailscaled status poll; default 10 s
	BackoffMin   time.Duration // default 1 s for the listen retry and admission; the link client uses the SDK default (100 ms) when this is unset
	BackoffMax   time.Duration // default 30 s
	DialTimeout  time.Duration // default 10 s
}

// Plugin runs the link and admission roles.
type Plugin struct {
	cfg Config
	api *tailscale.LocalAPI
	log *slog.Logger

	client *link.Client
	selfIP atomic.Value // the tailnet address, a string
}

// New makes a plugin.
func New(cfg Config) *Plugin {
	cfg.Tag = tailscale.NormaliseTag(cfg.Tag)
	// The link client keeps its own default (a restarted Warren is
	// reconnected to fast); the 1 s default is for the listen retry loop.
	clientMin := cfg.BackoffMin
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 10 * time.Second
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = time.Second
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 30 * time.Second
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	p := &Plugin{cfg: cfg, api: tailscale.NewLocalAPI(cfg.Socket), log: cfg.Log}
	p.client = &link.Client{Socket: p.linkSock(), Net: tsNet{&p.selfIP}, Log: cfg.Log,
		DialTimeout: cfg.DialTimeout, BackoffMin: clientMin, BackoffMax: cfg.BackoffMax}
	return p
}

// componentID is the base name of the component directory.
func (p *Plugin) componentID() string { return filepath.Base(p.cfg.Dir) }

// Run runs until ctx ends. It never gives up because Warren or tailscaled is
// away: sessions are re-made with backoff.
func (p *Plugin) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, f := range []func(context.Context){p.linkLoop, p.listenLoop, p.admissionLoop} {
		wg.Add(1)
		go func() { defer wg.Done(); f(ctx) }()
	}
	wg.Wait()
	return nil
}
