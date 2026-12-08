package svc

import (
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// Reserved is the service name of operators: callers on admin sockets.
const Reserved = "admin"

// NodeCaller is the service assertion Warren makes for remote operator calls.
const NodeCaller = "warren"

// Inbound modes.
const (
	InboundSocket = "socket" // the service listens on in.sock in its instance directory and speaks the stream request
	InboundRaw    = "raw"    // Warren connects to Listen and copies bytes at once
)

// Spec is what Warren knows about one service.
type Spec struct {
	ID string `json:"id"` // the service name
	// Program is the program that fills the role; its directory holds the
	// Managed means Warren expects a supervisor registration before routing.
	Managed bool `json:"managed,omitempty"`
	// service's sockets. Empty: a program named like the service.
	Program     string             `json:"program,omitempty"`
	Labels      map[string]string  `json:"labels,omitempty"`
	Annotations map[string]string  `json:"annotations,omitempty"`
	Protocols   []string           `json:"protocols,omitempty"`
	Allow       selector.PeerRules `json:"allow,omitempty"`
	Reach       selector.PeerRules `json:"reach,omitempty"`
	ToSockets   bool               `json:"toSockets,omitempty"`
	ServiceName string             `json:"serviceName,omitempty"`
	// Inbound is "socket" (default) or "raw".
	Inbound string `json:"inbound,omitempty"`
	// Listen is, for raw, the path of the unix socket the program listens on.
	Listen string `json:"listen,omitempty"`
}

const (
	maxLabels      = 64
	maxAnnotations = 64
	maxAnnotation  = 4096
	maxProtocols   = 32
	maxPatterns    = 256
)

func validWord(s string, max int) bool {
	if s == "" || len(s) > max {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !selector.IsWordChar(s[i]) {
			return false
		}
	}
	return true
}

// validNode accepts what member names can be, including "pi~2".
func validNode(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '~' || c == '.') {
			return false
		}
	}
	return true
}

// Validate checks the spec.
func (s *Spec) Validate() error {
	if object.IsReservedServiceName(s.ID) {
		return fmt.Errorf("%q is reserved", s.ID)
	}
	if !grammar.Service(s.ID) {
		return fmt.Errorf("bad service name %q", s.ID)
	}
	if s.Program != "" && !grammar.Service(s.Program) {
		return fmt.Errorf("bad program name %q", s.Program)
	}
	if len(s.Labels) > maxLabels {
		return errors.New("too many labels")
	}
	for k, v := range s.Labels {
		if !validWord(k, 253) || (v != "" && !validWord(v, 63)) {
			return fmt.Errorf("bad label %q=%q", k, v)
		}
	}
	if len(s.Annotations) > maxAnnotations {
		return errors.New("too many annotations")
	}
	for k, v := range s.Annotations {
		if !validWord(k, 253) || len(v) > maxAnnotation {
			return fmt.Errorf("bad annotation %q", k)
		}
	}
	if len(s.Protocols) > maxProtocols {
		return errors.New("too many protocols")
	}
	for _, p := range s.Protocols {
		if !validProtocol(p) {
			return fmt.Errorf("bad protocol %q", p)
		}
	}
	if len(s.Allow) > maxPatterns || len(s.Reach) > maxPatterns {
		return errors.New("too many patterns")
	}
	if err := s.Allow.Validate(); err != nil {
		return fmt.Errorf("allow: %w", err)
	}
	if err := s.Reach.Validate(); err != nil {
		return fmt.Errorf("reach: %w", err)
	}
	if s.ServiceName != "" && !selector.ValidUID(s.ServiceName) {
		return errors.New("serviceName must be a full uid")
	}
	switch s.Inbound {
	case "", InboundSocket:
		if s.Listen != "" {
			return errors.New("listen is only for inbound raw")
		}
	case InboundRaw:
		if s.Listen == "" {
			return errors.New("inbound raw needs listen")
		}
	default:
		return fmt.Errorf("bad inbound %q", s.Inbound)
	}
	return nil
}

func validProtocol(p string) bool {
	if p == "" || len(p) > 64 {
		return false
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c <= ' ' || c >= 0x7f || c == ',' {
			return false
		}
	}
	return true
}

func (s *Spec) raw() bool { return s.Inbound == InboundRaw }

func (s *Spec) program() string {
	if s.Program != "" {
		return s.Program
	}
	return s.ID
}

// parseAddress splits "service@node" with an optional "[route]" suffix,
// which is ignored for now.
func parseAddress(a string) (service, node string, ok bool) {
	if i := strings.IndexByte(a, '['); i >= 0 {
		if !strings.HasSuffix(a, "]") {
			return "", "", false
		}
		a = a[:i]
	}
	service, node, ok = strings.Cut(a, "@")
	if !ok || !grammar.Service(service) {
		return "", "", false
	}
	if object.CanonicalKey(node) == nil {
		return service, node, true
	}
	if child, host, dotted := strings.Cut(node, "."); dotted {
		ok = validChild(child) && grammar.DNSLabel(host) && len(host) <= selector.MaxChildName
	} else {
		ok = validNode(node)
	}
	return service, node, ok
}
