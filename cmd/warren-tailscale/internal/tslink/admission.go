package tslink

import (
	"context"
	"fmt"
	"net"

	"github.com/warren-mesh/warren-mesh/sdk/go/admission"
)

// admissionLoop holds the admission session (sdk/go/admission) until ctx ends.
func (p *Plugin) admissionLoop(ctx context.Context) {
	a := &admission.Plugin{Dir: p.cfg.Dir, Version: p.cfg.Version, Log: p.log,
		BackoffMin: p.cfg.BackoffMin, BackoffMax: p.cfg.BackoffMax,
		OnSession: func(s admission.Session) { p.log.Info("admission session up", "session", s.ID) },
		Judge: func(ctx context.Context, _ admission.Session, c admission.Check) admission.Verdict {
			return p.judge(ctx, c)
		}}
	_ = a.Run(ctx)
}

// judge answers one check. Only routes of this plugin's own component are
// judged; everything else is a pass.
func (p *Plugin) judge(ctx context.Context, c admission.Check) admission.Verdict {
	if c.Route == nil || c.Route.Component != p.componentID() {
		return admission.Pass()
	}
	reject := func(detail string) admission.Verdict { return admission.Reject("untrusted", detail) }
	host, _, err := net.SplitHostPort(c.Route.Address)
	if err != nil {
		host = c.Route.Address
	}
	name, tagged, err := p.api.Whois(ctx, host, p.cfg.Tag)
	if err != nil {
		return reject("whois failed: " + err.Error())
	}
	if !tagged {
		return reject("not tagged " + p.cfg.Tag)
	}
	// DECIDE: the claimed node name must equal the tailnet machine name
	// exactly; the machine name is the node name that is accepted.
	// A joiner checking the node its invite pointed at knows no name for it:
	// the tag is what matters then.
	if c.Claim == "" && c.Direction == "out" {
		return admission.Accept(name, p.cfg.Tag)
	}
	if name != c.Claim {
		return reject(fmt.Sprintf("claim %q does not match machine name %q", c.Claim, name))
	}
	return admission.Accept(name, p.cfg.Tag)
}
