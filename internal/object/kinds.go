package object

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// kindDef describes one kind: where it lives, whether it is a wish or a
// fact, and how to check and decode its spec or body.
type kindDef struct {
	group     string
	scope     ScopeClass
	fact      bool
	fixedName bool
	spec      func() any
	check     func(o *Object, raw json.RawMessage) error
}

// codec is the decoder and checker of one kind's spec or body, built from a
// Go type. The checker decodes leniently (unknown fields are a separate
// concern, see UnknownFields) and requires a JSON object.
type codec struct {
	spec  func() any
	check func(o *Object, raw json.RawMessage) error
}

func mk[T any](check func(o *Object, s *T) error) codec {
	return codec{
		spec: func() any { return new(T) },
		check: func(o *Object, raw json.RawMessage) error {
			if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
				return invalidf("%s spec or body must be a JSON object", o.Kind)
			}
			var s T
			if err := decodeLenient(raw, &s); err != nil {
				return invalidf("%s: %v", o.Kind, err)
			}
			if check == nil {
				return nil
			}
			return check(o, &s)
		},
	}
}

var kinds map[string]*kindDef

func init() {
	def := func(group string, scope ScopeClass, fact, fixed bool, c codec) *kindDef {
		return &kindDef{group: group, scope: scope, fact: fact, fixedName: fixed, spec: c.spec, check: c.check}
	}
	kinds = map[string]*kindDef{
		KindProgram:         def(GroupWarren, ScopeNode, false, false, mk(checkProgram)),
		KindExternalProgram: def(GroupWarren, ScopeNode, false, false, mk[struct{}](nil)),
		KindService:         def(GroupWarren, ScopeNode, false, false, mk(checkService)),
		KindChild:           def(GroupWarren, ScopeNode, false, false, mk(checkChild)),
		KindLink:            def(GroupPlugin, ScopeNode, false, false, mk(checkLink)),
		KindAdmission:       def(GroupPlugin, ScopeNode, false, false, mk(checkAdmission)),
		KindSupervisor:      def(GroupPlugin, ScopeNode, false, false, mk(checkSupervisor)),
		KindStoreAccess:     def(GroupPlugin, ScopeNode, false, false, mk(checkStoreAccess)),
		KindNodePolicy:      def(GroupWarren, ScopeNode, false, true, mk(checkNodePolicy)),
		KindNode:            def(GroupWarren, ScopeNode, false, true, mk(checkNode)),
		KindDistribution:    def(GroupWarren, ScopeCreator, false, false, mk(checkDistribution)),
		KindRollout:         def(GroupWarren, ScopeCreator, false, false, mk(checkRollout)),
		KindSecret:          def(GroupWarren, ScopeCreator, false, false, mk(checkSecret)),
		KindServiceName:     def(GroupWarren, ScopeCreator, false, false, mk[struct{}](nil)),
		KindEndorsement:     def(GroupWarren, ScopeAuthor, true, false, mk(checkEndorsement)),
		KindLeave:           def(GroupWarren, ScopeAuthor, true, true, mk(checkLeave)),
		KindStatus:          def(GroupWarren, ScopeAuthor, true, false, mk(checkStatus)),
	}
}

// ---- shared field checks ----

var (
	artifactRE = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	platformRE = regexp.MustCompile(`^[a-z0-9_]+/[a-z0-9_]+$`)
	// secretValueRE is a Secret value name: it becomes a file name in the
	// instance directory and may become an environment variable, so it is
	// portable and never "." or "..".
	secretValueRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,62}$`)
)

func checkDuration(field, s string) error {
	if s == "" {
		return nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return invalidf("%s %q is not a non-negative duration", field, s)
	}
	return nil
}

// The upper bounds of a Program's durations. A stop waits up to
// stopTimeout for the process to end before killing it, and a supervisor
// keeps a retired instance running for replace.grace. The SDK supervisor
// applies the same bounds to what it is given.
const (
	MaxStopTimeout  = 10 * time.Minute
	MaxReplaceGrace = 24 * time.Hour
)

func checkDurationMax(field, s string, limit time.Duration) error {
	if err := checkDuration(field, s); err != nil || s == "" {
		return err
	}
	if d, _ := time.ParseDuration(s); d > limit {
		return invalidf("%s %q is longer than %s", field, s, limit)
	}
	return nil
}

func checkOneOf(field, s string, allowed ...string) error {
	if s == "" {
		return nil
	}
	for _, a := range allowed {
		if s == a {
			return nil
		}
	}
	return invalidf("%s %q is not one of %s", field, s, strings.Join(allowed, ", "))
}

func checkLabel(field, s string) error {
	if !IsDNSLabel(s) {
		return invalidf("%s %q is not a DNS label", field, s)
	}
	return nil
}

func checkProgramRef(field, s string) error {
	if len(s) > MaxNodeScopedName || !IsDNSLabel(s) {
		return invalidf("%s %q is not a program name", field, s)
	}
	return nil
}

func checkKeys(field string, keys []string) error {
	seen := map[string]bool{}
	for _, k := range keys {
		if err := CanonicalKey(k); err != nil {
			return err
		}
		if seen[k] {
			return invalidf("%s lists %s twice", field, k)
		}
		seen[k] = true
	}
	return nil
}

// peerRulesType and the other selector shapes the walker and the checks use.
var (
	peerRulesType     = reflect.TypeOf([]selector.PeerRule(nil))
	nodeSelectorType  = reflect.TypeOf(selector.NodeSelector{})
	nodeSelectorsType = reflect.TypeOf([]selector.NodeSelector(nil))
)

func init() {
	rawWalkers["peerrules"] = func(raw json.RawMessage, p string) keyFinding { return walkKeys(raw, peerRulesType, p) }
	rawWalkers["nodeselector"] = func(raw json.RawMessage, p string) keyFinding { return walkKeys(raw, nodeSelectorType, p) }
	rawWalkers["nodeselectors"] = func(raw json.RawMessage, p string) keyFinding { return walkKeys(raw, nodeSelectorsType, p) }
	rawWalkers["distobjects"] = walkDistObjects
}

// prepareSelector runs the key walk over raw for a selector shape. A case
// alias is invalid. Unknown keys are not (they are reported by
// UnknownFields, and the version stays relayable), but they must not switch
// validation off: they are dropped and the known fields are checked in full,
// so validity never depends on a caller running UnknownFields first.
//
// skip is true when pruning left an object with nothing: every key was
// unknown, so there is nothing to validate and UnknownFields reports it.
func prepareSelector(field string, raw json.RawMessage, t reflect.Type) (out json.RawMessage, skip bool, err error) {
	f := walkKeys(raw, t, field)
	if len(f.alias) > 0 {
		return nil, false, invalidf("%s: key %q differs from a field only by case", field, f.alias[0])
	}
	if len(f.unknown) > 0 {
		var emptied bool
		out = pruneUnknown(raw, t, &emptied)
		return out, emptied, nil
	}
	return raw, false, nil
}

// checkPeerRules validates a list of peer rules (strings or maps) in
// position ctx: node-scoped (0), or MeshScoped inside a Distribution.
func checkPeerRules(field string, raw json.RawMessage, ctx selector.Context) error {
	if len(raw) == 0 {
		return nil
	}
	raw, skip, err := prepareSelector(field, raw, peerRulesType)
	if err != nil || skip {
		return err
	}
	var rules selector.PeerRules
	if err := json.Unmarshal(raw, &rules); err != nil {
		return invalidf("%s: %v", field, err)
	}
	if len(rules) > 256 {
		return invalidf("%s has more than 256 rules", field)
	}
	if err := rules.ValidateIn(ctx); err != nil {
		return invalidf("%s: %v", field, err)
	}
	return nil
}

// checkRestrictedNodes validates the `nodes` list of a Distribution or
// Secret: restricted, mesh-scoped selectors, ORed. A single object is not
// accepted: the field is documented as a list, and the list form is what
// NodeSelectors decodes.
func checkRestrictedNodes(field string, raw json.RawMessage) error {
	if len(raw) == 0 {
		return invalidf("%s is required", field)
	}
	raw, skip, err := prepareSelector(field, raw, nodeSelectorsType)
	if err != nil || skip {
		return err
	}
	var sels selector.NodeSelectors
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		return invalidf("%s must be a list of selectors", field)
	}
	if err := json.Unmarshal(raw, &sels); err != nil {
		return invalidf("%s: %v", field, err)
	}
	if len(sels) == 0 || len(sels) > 256 {
		return invalidf("%s needs 1 to 256 selectors", field)
	}
	if err := sels.ValidateIn(selector.Restricted | selector.MeshScoped); err != nil {
		return invalidf("%s: %v", field, err)
	}
	return nil
}

func checkStrings(field string, ss []string, max int) error {
	for _, s := range ss {
		if s == "" || len(s) > max {
			return invalidf("%s entry %q", field, s)
		}
	}
	return nil
}

func checkObjectRaw(field string, raw json.RawMessage) error {
	if len(raw) == 0 {
		return nil
	}
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return invalidf("%s must be a JSON object", field)
	}
	return nil
}

// ---- Program ----

type programSpec struct {
	Path        string            `json:"path,omitempty"`
	Artifact    string            `json:"artifact,omitempty"`
	Args        []string          `json:"args,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	Workdir     string            `json:"workdir,omitempty"`
	Restart     string            `json:"restart,omitempty"`
	StopTimeout string            `json:"stopTimeout,omitempty"`
	Replace     *struct {
		Ready string `json:"ready,omitempty"`
		Grace string `json:"grace,omitempty"`
	} `json:"replace,omitempty"`
	Enabled *bool           `json:"enabled,omitempty"`
	Secrets []programSecret `json:"secrets,omitempty"`
}

type programSecret struct {
	Name     string `json:"name"`
	From     string `json:"from"`
	As       string `json:"as"`
	OnChange string `json:"onChange,omitempty"`
}

func checkProgram(o *Object, s *programSpec) error {
	if (s.Path == "") == (s.Artifact == "") {
		return invalidf("Program needs exactly one of path and artifact")
	}
	if s.Artifact != "" && !artifactRE.MatchString(s.Artifact) {
		return invalidf("artifact %q is not sha256:<hex>", s.Artifact)
	}
	for k := range s.Env {
		if k == "" || strings.Contains(k, "=") {
			return invalidf("env name %q", k)
		}
	}
	if err := checkDurationMax("stopTimeout", s.StopTimeout, MaxStopTimeout); err != nil {
		return err
	}
	if r := s.Replace; r != nil {
		if err := checkOneOf("replace.ready", r.Ready, "presence", "socket", "started"); err != nil {
			return err
		}
		if err := checkDurationMax("replace.grace", r.Grace, MaxReplaceGrace); err != nil {
			return err
		}
	}
	if len(s.Secrets) > 64 {
		return invalidf("more than 64 secrets")
	}
	names := map[string]bool{}
	for _, sec := range s.Secrets {
		if err := checkLabel("secrets name", sec.Name); err != nil {
			return err
		}
		if names[sec.Name] {
			return invalidf("secrets name %q is not unique", sec.Name)
		}
		names[sec.Name] = true
		if err := CanonicalKey(sec.From); err != nil {
			return err
		}
		if sec.As == "" {
			return invalidf("secret %q needs as: file, api or env", sec.Name)
		}
		if err := checkOneOf("secrets as", sec.As, "file", "api", "env"); err != nil {
			return err
		}
		if err := checkOneOf("secrets onChange", sec.OnChange, "restart", "notify"); err != nil {
			return err
		}
	}
	return nil
}

// ---- Service, Child ----

type serviceSpec struct {
	Program   string          `json:"program"`
	Protocols []string        `json:"protocols,omitempty"`
	Allow     json.RawMessage `json:"allow,omitempty" wk:"peerrules"`
	Reach     json.RawMessage `json:"reach,omitempty" wk:"peerrules"`
	Sockets   *struct {
		To bool `json:"to,omitempty"`
	} `json:"sockets,omitempty"`
	Inbound     string `json:"inbound,omitempty"`
	Listen      string `json:"listen,omitempty"`
	ServiceName string `json:"serviceName,omitempty"`
}

// IsReservedServiceName reports names no service or child service may take:
// "admin" is the caller of admin sockets and "warren" the caller Warren
// asserts for remote operators (warren@<node>).
func IsReservedServiceName(n string) bool { return n == "admin" || n == "warren" }

func checkService(o *Object, s *serviceSpec) error {
	if IsReservedServiceName(o.Metadata.Name) {
		return invalidf("service name %q is reserved", o.Metadata.Name)
	}
	if err := checkProgramRef("program", s.Program); err != nil {
		return err
	}
	if err := checkStrings("protocols", s.Protocols, 64); err != nil {
		return err
	}
	if err := checkPeerRules("allow", s.Allow, o.ctx); err != nil {
		return err
	}
	if err := checkPeerRules("reach", s.Reach, o.ctx); err != nil {
		return err
	}
	if err := checkOneOf("inbound", s.Inbound, "stream", "raw"); err != nil {
		return err
	}
	if s.ServiceName != "" && !IsBase32ID(s.ServiceName) {
		return invalidf("serviceName %q is not a full uid", s.ServiceName)
	}
	return nil
}

// MaxChildren is the most Child objects a node holds.
const MaxChildren = 16

type childSpec struct {
	Services []struct {
		Name      string          `json:"name"`
		Protocols []string        `json:"protocols,omitempty"`
		Allow     json.RawMessage `json:"allow,omitempty" wk:"peerrules"`
		Inbound   string          `json:"inbound,omitempty"`
	} `json:"services,omitempty"`
	Reach json.RawMessage `json:"reach,omitempty" wk:"peerrules"`
}

func checkChild(o *Object, s *childSpec) error {
	names := map[string]bool{}
	for _, sv := range s.Services {
		if err := checkLabel("child service name", sv.Name); err != nil {
			return err
		}
		if IsReservedServiceName(sv.Name) {
			return invalidf("child service name %q is reserved", sv.Name)
		}
		if names[sv.Name] {
			return invalidf("child service %q listed twice", sv.Name)
		}
		names[sv.Name] = true
		if err := checkStrings("protocols", sv.Protocols, 64); err != nil {
			return err
		}
		if err := checkPeerRules("allow", sv.Allow, o.ctx); err != nil {
			return err
		}
		if err := checkOneOf("inbound", sv.Inbound, "stream", "raw"); err != nil {
			return err
		}
	}
	return checkPeerRules("reach", s.Reach, o.ctx)
}

// ---- plugin roles ----

type linkSpec struct {
	Program  string `json:"program"`
	Priority *int   `json:"priority,omitempty"`
	// Config is this node's own values; Shared holds what every node of the
	// mesh must carry identically (a joiner is warned when it differs from
	// its sponsor's).
	Config json.RawMessage `json:"config,omitempty"`
	Shared json.RawMessage `json:"shared,omitempty"`
}

// MaxLinkSection bounds the config and the shared section of a Link each.
const MaxLinkSection = 64 << 10

func checkLink(o *Object, s *linkSpec) error {
	if err := checkProgramRef("program", s.Program); err != nil {
		return err
	}
	if s.Priority != nil && *s.Priority < 0 {
		return invalidf("priority %d is negative", *s.Priority)
	}
	for field, raw := range map[string]json.RawMessage{"config": s.Config, "shared": s.Shared} {
		if err := checkObjectRaw(field, raw); err != nil {
			return err
		}
		if len(raw) > MaxLinkSection {
			return invalidf("%s is above the %d byte limit", field, MaxLinkSection)
		}
	}
	return nil
}

type admissionSpec struct {
	Program string          `json:"program"`
	Timeout string          `json:"timeout,omitempty"`
	Config  json.RawMessage `json:"config,omitempty"`
}

// MaxAdmissionTimeout bounds an Admission role's verdict timeout. A joiner
// waits for the sponsor's admission, and a join holds one of the few join
// slots meanwhile, so the wait cannot be open ended.
const MaxAdmissionTimeout = 60 * time.Second

func checkAdmission(o *Object, s *admissionSpec) error {
	if err := checkProgramRef("program", s.Program); err != nil {
		return err
	}
	if err := checkDuration("timeout", s.Timeout); err != nil {
		return err
	}
	if d, _ := time.ParseDuration(s.Timeout); d > MaxAdmissionTimeout {
		return invalidf("timeout %q is above the %s limit", s.Timeout, MaxAdmissionTimeout)
	}
	return checkObjectRaw("config", s.Config)
}

type supervisorSpec struct {
	Program string          `json:"program"`
	Config  json.RawMessage `json:"config,omitempty"`
}

func checkSupervisor(o *Object, s *supervisorSpec) error {
	if err := checkProgramRef("program", s.Program); err != nil {
		return err
	}
	return checkObjectRaw("config", s.Config)
}

type storeAccessSpec struct {
	Program  string   `json:"program"`
	Read     []string `json:"read,omitempty"`
	Write    []string `json:"write,omitempty"`
	Apply    bool     `json:"apply,omitempty"`
	Children bool     `json:"children,omitempty"`
	Keys     bool     `json:"keys,omitempty"`
	Secrets  bool     `json:"secrets,omitempty"`
}

func checkStoreAccess(o *Object, s *storeAccessSpec) error {
	if err := checkProgramRef("program", s.Program); err != nil {
		return err
	}
	for _, k := range s.Read {
		if !Known(k) {
			return invalidf("read lists unknown kind %q", k)
		}
	}
	for _, k := range s.Write {
		if k != KindStatus {
			return invalidf("StoreAccess may write only Status, not %q", k)
		}
	}
	return nil
}

// ---- NodePolicy, Node ----

type nodePolicySpec struct {
	Accept  []AcceptRule    `json:"accept"`
	Inbound json.RawMessage `json:"inbound,omitempty" wk:"peerrules"`
	Listen  *bool           `json:"listen,omitempty"`
	Relay   *bool           `json:"relay,omitempty"`
}

// AcceptRule is one grant of a NodePolicy: who may request or create which
// kinds.
type AcceptRule struct {
	Name  string          `json:"name,omitempty"`
	Kinds []string        `json:"kinds"`
	From  json.RawMessage `json:"from" wk:"nodeselector"`
}

// Grantable kinds beyond the object kinds: the remote reads,
// and `*` for full management.
const (
	GrantAll    = "*"
	GrantLogs   = "logs"
	GrantStatus = "status"
)

// Grantable reports whether k may appear in an accept rule's kinds: a
// node-scoped kind, Distribution, Secret, `logs`, `status` or `*`.
func Grantable(k string) bool {
	switch k {
	case GrantAll, GrantLogs, GrantStatus, KindDistribution, KindSecret:
		return true
	}
	return NodeScoped(k)
}

func checkNodePolicy(o *Object, s *nodePolicySpec) error {
	if s.Accept == nil {
		return invalidf("NodePolicy needs accept (use [] for none)")
	}
	if len(s.Accept) > 256 {
		return invalidf("more than 256 accept rules")
	}
	names := map[string]bool{}
	for i, r := range s.Accept {
		if r.Name != "" {
			if err := checkLabel("accept name", r.Name); err != nil {
				return err
			}
			if names[r.Name] {
				return invalidf("accept name %q is not unique", r.Name)
			}
			names[r.Name] = true
		}
		if len(r.Kinds) == 0 {
			return invalidf("accept rule %d lists no kinds", i)
		}
		seen := map[string]bool{}
		for _, k := range r.Kinds {
			if !Grantable(k) {
				return invalidf("accept rule %d: kind %q is not grantable", i, k)
			}
			if seen[k] {
				return invalidf("accept rule %d lists %q twice", i, k)
			}
			seen[k] = true
		}
		if seen[GrantAll] && len(seen) > 1 {
			return invalidf("accept rule %d mixes * with other kinds", i)
		}
		if len(r.From) == 0 {
			return invalidf("accept rule %d needs a from selector", i)
		}
		fromRaw, skip, err := prepareSelector("from", r.From, nodeSelectorType)
		if err != nil {
			return err
		}
		if skip {
			continue
		}
		var from selector.NodeSelector
		if err := json.Unmarshal(fromRaw, &from); err != nil {
			return invalidf("accept rule %d: %v", i, err)
		}
		// The selector package owns the rule: restricted, rule-free, and
		// exact keys only for * or NodePolicy.
		if err := selector.CheckAcceptRule(r.Name, r.Kinds, from); err != nil {
			return invalidf("accept rule %d: %v", i, err)
		}
	}
	return checkPeerRules("inbound", s.Inbound, 0)
}

type nodeSpec struct {
	Labels   map[string]string `json:"labels,omitempty"`
	LogLevel string            `json:"logLevel,omitempty"`
	Trust    *struct {
		Keys []string `json:"keys,omitempty"`
	} `json:"trust,omitempty"`
}

func checkNode(o *Object, s *nodeSpec) error {
	for k := range s.Labels {
		if k == "" {
			return invalidf("empty label key")
		}
	}
	if err := checkOneOf("logLevel", s.LogLevel, "debug", "info", "warn", "error"); err != nil {
		return err
	}
	if s.Trust != nil {
		return checkKeys("trust.keys", s.Trust.Keys)
	}
	return nil
}

// ---- Distribution, Rollout, Secret ----

type distributionSpec struct {
	Nodes   json.RawMessage `json:"nodes" wk:"nodeselectors"`
	Version string          `json:"version,omitempty"`
	Bundles map[string]struct {
		SHA256 string `json:"sha256"`
		Format int    `json:"format,omitempty"`
	} `json:"bundles,omitempty"`
	Objects []json.RawMessage `json:"objects,omitempty" wk:"distobjects"`
	Rollout string            `json:"rollout,omitempty"`
	Adopt   []struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
		Base string `json:"base"`
	} `json:"adopt,omitempty"`
}

// distributable are the kinds a Distribution may carry.
var distributable = map[string]bool{
	KindProgram: true, KindExternalProgram: true, KindService: true, KindChild: true,
	KindLink: true, KindAdmission: true, KindSupervisor: true, KindStoreAccess: true,
}

// Distributable reports whether a Distribution may carry kind.
func Distributable(kind string) bool { return distributable[kind] }

func checkDistribution(o *Object, s *distributionSpec) error {
	if err := checkRestrictedNodes("nodes", s.Nodes); err != nil {
		return err
	}
	if (len(s.Bundles) == 0) == (len(s.Objects) == 0) {
		return invalidf("Distribution needs exactly one of bundles and objects")
	}
	for p, b := range s.Bundles {
		if !platformRE.MatchString(p) {
			return invalidf("bundle platform %q", p)
		}
		if len(b.SHA256) != 64 || !artifactRE.MatchString("sha256:"+b.SHA256) {
			return invalidf("bundle %s sha256", p)
		}
	}
	if err := checkOneOf("rollout", s.Rollout, "required", "none"); err != nil {
		return err
	}
	if len(s.Objects) > 256 {
		return invalidf("more than 256 objects")
	}
	ids := map[Identity]bool{}
	for i, raw := range s.Objects {
		id, err := checkDistObject(raw)
		if err != nil {
			return fmt.Errorf("%w (objects[%d])", err, i)
		}
		if ids[id] {
			return invalidf("objects[%d] repeats %s/%s", i, id.Kind, id.Name)
		}
		ids[id] = true
	}
	for _, a := range s.Adopt {
		if !Distributable(a.Kind) {
			return invalidf("adopt kind %q", a.Kind)
		}
		if err := ValidName(a.Kind, a.Name); err != nil {
			return err
		}
		if _, err := ParseDigest(a.Base); err != nil {
			return err
		}
	}
	return nil
}

// checkDistObject validates an object inside a Distribution: one of the
// eight distributable kinds, without scope, created or uid.
func checkDistObject(raw json.RawMessage) (Identity, error) {
	var o Object
	var id Identity
	if err := decodeLenient(raw, &o); err != nil {
		return id, invalidf("distributed object: %v", err)
	}
	if f := walkKeys(raw, reflect.TypeOf(o), ""); len(f.alias) > 0 || len(f.unknown) > 0 {
		return id, invalidf("distributed object has unknown or case-aliased key %q", append(f.alias, f.unknown...)[0])
	}
	// Selectors inside a mesh-scoped object may not use `by: rule:<name>`.
	o.ctx = selector.MeshScoped
	def, ok := kinds[o.Kind]
	if !ok || !Distributable(o.Kind) {
		return id, invalidf("a Distribution may not carry kind %q", o.Kind)
	}
	if o.APIVersion != def.group {
		return id, invalidf("%s belongs to %s", o.Kind, def.group)
	}
	m := o.Metadata
	if m.Scope != "" || !m.Created.IsZero() || m.UID != "" || len(m.Owners) > 0 {
		return id, invalidf("distributed objects carry no scope, created, uid or owners")
	}
	if err := ValidName(o.Kind, m.Name); err != nil {
		return id, err
	}
	if len(o.Body) > 0 || len(o.Spec) == 0 {
		return id, invalidf("distributed %s needs a spec", o.Kind)
	}
	for k := range m.Annotations {
		if strings.HasPrefix(k, AnnPrefix) {
			return id, invalidf("distributed objects carry no %s annotations", AnnPrefix)
		}
	}
	if err := def.check(&o, o.Spec); err != nil {
		return id, err
	}
	return Identity{Kind: o.Kind, Name: m.Name}, nil
}

// walkDistObjects finds unknown spec keys inside a Distribution's objects,
// each judged against its own kind.
func walkDistObjects(raw json.RawMessage, path string) keyFinding {
	var out keyFinding
	var o Object
	if decodeLenient(raw, &o) != nil {
		return out
	}
	def, ok := kinds[o.Kind]
	if !ok || len(o.Spec) == 0 {
		return out
	}
	return walkKeys(o.Spec, reflect.TypeOf(def.spec()), path+".spec")
}

type rolloutSpec struct {
	Distribution string     `json:"distribution"`
	Waves        [][]string `json:"waves,omitempty"`
	Healthy      *struct {
		Running string   `json:"running,omitempty"`
		Present []string `json:"present,omitempty"`
		Timeout string   `json:"timeout,omitempty"`
	} `json:"healthy,omitempty"`
	OnFailure string   `json:"onFailure,omitempty"`
	Paused    bool     `json:"paused,omitempty"`
	Skip      []string `json:"skip,omitempty"`
}

func checkRollout(o *Object, s *rolloutSpec) error {
	if _, err := ParseDigest(s.Distribution); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, w := range s.Waves {
		if len(w) == 0 {
			return invalidf("empty wave")
		}
		if err := checkKeys("waves", w); err != nil {
			return err
		}
		for _, k := range w {
			if seen[k] {
				return invalidf("%s is in two waves", k)
			}
			seen[k] = true
		}
	}
	if h := s.Healthy; h != nil {
		if err := checkDuration("healthy.running", h.Running); err != nil {
			return err
		}
		if err := checkDuration("healthy.timeout", h.Timeout); err != nil {
			return err
		}
		for _, p := range h.Present {
			if err := checkLabel("healthy.present", p); err != nil {
				return err
			}
		}
	}
	if err := checkOneOf("onFailure", s.OnFailure, "rollback", "halt"); err != nil {
		return err
	}
	return checkKeys("skip", s.Skip)
}

const (
	SealPrefix  = "hpke1:"
	ValuePrefix = "aesgcm1:"
	// EpochBytes is the length of a Secret epoch.
	EpochBytes = 16
	// MaxSecretValues bounds the values of one Secret.
	MaxSecretValues = 256
)

type secretSpec struct {
	Nodes      json.RawMessage   `json:"nodes" wk:"nodeselectors"`
	Programs   []string          `json:"programs,omitempty"`
	Epoch      string            `json:"epoch"`
	Recipients []secretRecipient `json:"recipients"`
	Data       map[string]string `json:"data,omitempty"`
}

type secretRecipient struct {
	Key    string `json:"key"`
	Sealed string `json:"sealed"`
}

func checkSecret(o *Object, s *secretSpec) error {
	if err := checkRestrictedNodes("nodes", s.Nodes); err != nil {
		return err
	}
	for _, p := range s.Programs {
		if err := checkProgramRef("programs", p); err != nil {
			return err
		}
	}
	ep, err := decodeB64(s.Epoch)
	if err != nil || len(ep) != EpochBytes {
		return invalidf("epoch must be %d random bytes, base64url", EpochBytes)
	}
	if len(s.Recipients) == 0 || len(s.Recipients) > 2048 {
		return invalidf("Secret needs 1 to 2048 recipients")
	}
	seen, creator := map[string]bool{}, false
	for _, r := range s.Recipients {
		if err := CanonicalKey(r.Key); err != nil {
			return err
		}
		if seen[r.Key] {
			return invalidf("recipient %s twice", r.Key)
		}
		seen[r.Key] = true
		creator = creator || r.Key == o.Metadata.Scope
		if !strings.HasPrefix(r.Sealed, SealPrefix) || len(r.Sealed) == len(SealPrefix) {
			return invalidf("recipient sealed value must start with %s", SealPrefix)
		}
	}
	if !creator {
		return invalidf("the creator is always a recipient")
	}
	if len(s.Data) > MaxSecretValues {
		return invalidf("Secret has more than %d values", MaxSecretValues)
	}
	folded := map[string]bool{}
	for name, v := range s.Data {
		if !secretValueRE.MatchString(name) {
			return invalidf("data name %q: letters, digits, '.', '_' and '-', not starting with '.' or '-', at most 63", name)
		}
		// Value names become file names, and some file systems fold case.
		if folded[strings.ToLower(name)] {
			return invalidf("data names %q differ only in case", name)
		}
		folded[strings.ToLower(name)] = true
		if !strings.HasPrefix(v, ValuePrefix) || len(v) == len(ValuePrefix) {
			return invalidf("data value must start with %s", ValuePrefix)
		}
	}
	return nil
}

// ---- facts ----

// ValidClaim reports whether c is a claim: member, name, operator,
// label:<k>=<v> or ServiceName:<uid>. Label keys and values use the
// selector's word characters, and a ServiceName claim a full uid, so a claim
// that can be written can also be selected.
func ValidClaim(c string) bool {
	switch c {
	case "member", "name", "operator":
		return true
	}
	if uid, ok := strings.CutPrefix(c, "ServiceName:"); ok {
		return selector.ValidUID(uid)
	}
	rest, ok := strings.CutPrefix(c, "label:")
	if !ok || len(c) > 256 {
		return false
	}
	k, v, ok := strings.Cut(rest, "=")
	if !ok || k == "" {
		return false
	}
	for _, part := range []string{k, v} {
		for i := 0; i < len(part); i++ {
			if !selector.IsWordChar(part[i]) {
				return false
			}
		}
	}
	return true
}

// EndorsementBody is the body of an Endorsement.
type EndorsementBody struct {
	Subject string  `json:"subject"`
	Claim   string  `json:"claim"`
	Value   string  `json:"value,omitempty"` // claim `name`: the name claimed
	Name    string  `json:"name,omitempty"`  // claim `member`: the name admitted under
	Via     string  `json:"via,omitempty"`
	Expires *string `json:"expires"` // RFC 3339 or null
}

// EndorsementBody decodes the body of an Endorsement version.
func (v *Version) EndorsementBody() (*EndorsementBody, error) {
	if v.Object.Kind != KindEndorsement || v.Deleted {
		return nil, fmt.Errorf("object: %s has no endorsement body", v.Key())
	}
	var b EndorsementBody
	if err := decodeLenient(v.Object.Body, &b); err != nil {
		return nil, err
	}
	return &b, nil
}

// ExpiresAt returns the expiry time, or ok=false when it never expires.
func (b *EndorsementBody) ExpiresAt() (t time.Time, ok bool) {
	if b.Expires == nil {
		return t, false
	}
	t, err := time.Parse(time.RFC3339, *b.Expires)
	return t, err == nil
}

func checkEndorsement(o *Object, b *EndorsementBody) error {
	if err := CanonicalKey(b.Subject); err != nil {
		return err
	}
	if !ValidClaim(b.Claim) {
		return invalidf("claim %q", b.Claim)
	}
	if want := EndorsementName(b.Subject, b.Claim); o.Metadata.Name != want {
		return invalidf("endorsement name does not match its subject and claim")
	}
	switch b.Claim {
	case "name":
		if b.Value == "" || len(b.Value) > MaxNodeScopedName || !IsDNSLabel(b.Value) {
			return invalidf("name claim needs a value that is a DNS label of at most %d bytes", MaxNodeScopedName)
		}
	case "member":
		if b.Name != "" && (len(b.Name) > MaxNodeScopedName || !IsDNSLabel(b.Name)) {
			return invalidf("member name %q", b.Name)
		}
	}
	if len(b.Via) > 32 {
		return invalidf("via too long")
	}
	if b.Expires != nil {
		if _, err := time.Parse(time.RFC3339, *b.Expires); err != nil {
			return invalidf("expires %q is not RFC 3339", *b.Expires)
		}
	}
	return nil
}

// MaxLeaveInventory is the most digests a Leave lists.
const MaxLeaveInventory = 2000

// LeaveBody is the body of a Leave: the departure inventory.
type LeaveBody struct {
	Inventory []string `json:"inventory"`
}

// LeaveBody decodes the body of a Leave version.
func (v *Version) LeaveBody() (*LeaveBody, error) {
	if v.Object.Kind != KindLeave {
		return nil, fmt.Errorf("object: %s is not a Leave", v.Key())
	}
	var b LeaveBody
	if err := decodeLenient(v.Object.Body, &b); err != nil {
		return nil, err
	}
	return &b, nil
}

func checkLeave(o *Object, b *LeaveBody) error {
	if len(b.Inventory) > MaxLeaveInventory {
		return invalidf("Leave inventory of %d digests, at most %d", len(b.Inventory), MaxLeaveInventory)
	}
	seen := map[string]bool{}
	for _, d := range b.Inventory {
		if _, err := ParseDigest(d); err != nil {
			return err
		}
		if seen[d] {
			return invalidf("Leave inventory lists %s twice", d)
		}
		seen[d] = true
	}
	return nil
}

// StatusBody is the body of a Status.
type StatusBody struct {
	State   string `json:"state"`
	Since   string `json:"since,omitempty"`
	Detail  string `json:"detail,omitempty"`
	Subject string `json:"subject,omitempty"` // full digest
}

// MaxStatusDetail bounds a Status detail in bytes.
const MaxStatusDetail = 4096

// StatusBodyBudget is the largest body a Warren-published Status may have.
// It is well under MaxPayload, which also holds the object's metadata.
const StatusBodyBudget = MaxPayload / 4 * 3

// FitStatus is the last guard before Warren signs a Status of its own (never
// one a program wrote: that is published as written or refused). If the body,
// as signing encodes it, is over StatusBodyBudget it is shrunk, in this order,
// until it fits and still checks as a Status:
//
//  1. every instance entry loses its detail (error, exit, spec, problem) and
//     keeps only its identity, state, current mark and restart count; the
//     count of instances stays;
//  2. every list, at the top or one object down, is cut to shrunkListLen
//     entries, and "<field>Omitted" says how many went (added to a count the
//     body already has);
//  3. only the state, since and subject are kept, with a short detail that
//     says the Status was shrunk.
//
// The result is always signable and carries the state it had, when that is a
// valid one (a state that is empty or over 64 bytes becomes "unknown"), so a
// peer never keeps seeing an old state because Warren could not sign a new
// one. It returns the size the body was, or 0 when it fits and o is
// unchanged.
func FitStatus(o Object) (Object, int) {
	if o.Kind != KindStatus || signedSize(o.Body) <= StatusBodyBudget {
		return o, 0
	}
	was := signedSize(o.Body)
	fits := func(raw []byte) bool {
		var b StatusBody
		return signedSize(raw) <= StatusBodyBudget && json.Unmarshal(raw, &b) == nil && checkStatus(&o, &b) == nil
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(o.Body, &m) == nil {
		shrinkInstances(m)
		if raw, _ := json.Marshal(m); fits(raw) {
			o.Body = raw
			return o, was
		}
		cutLists(m, 1)
		if raw, _ := json.Marshal(m); fits(raw) {
			o.Body = raw
			return o, was
		}
	}
	var b StatusBody
	_ = json.Unmarshal(o.Body, &b)
	if b.State == "" || len(b.State) > 64 {
		b.State = "unknown"
	}
	b.Detail = fmt.Sprintf("status shrunk: it was %d bytes, over the limit of %d; the state is kept", was, StatusBodyBudget)
	if len(b.Since) > 64 {
		b.Since = ""
	}
	if _, err := ParseDigest(b.Subject); err != nil {
		b.Subject = ""
	}
	o.Body, _ = json.Marshal(b)
	return o, was
}

// shrunkListLen is how many entries of a list a shrunk Status keeps.
const shrunkListLen = 16

var instanceKeep = map[string]bool{"program": true, "instance": true, "state": true, "launch": true, "restarts": true, "current": true}

// signedSize is the size of a body as signing encodes it (compacted, with
// HTML escaped), which is what the payload limit applies to.
func signedSize(raw []byte) int {
	enc, err := json.Marshal(json.RawMessage(raw))
	if err != nil {
		return len(raw)
	}
	return len(enc)
}

func shrinkInstances(m map[string]json.RawMessage) {
	delete(m, "lastExit")
	var list []map[string]json.RawMessage
	if json.Unmarshal(m["instances"], &list) != nil {
		return
	}
	for _, in := range list {
		for k := range in {
			if !instanceKeep[k] {
				delete(in, k)
			}
		}
	}
	m["instances"], _ = json.Marshal(list)
}

func cutLists(m map[string]json.RawMessage, depth int) {
	for k, v := range m {
		var list []json.RawMessage
		if json.Unmarshal(v, &list) == nil && len(list) > shrunkListLen {
			m[k], _ = json.Marshal(list[:shrunkListLen])
			more := len(list) - shrunkListLen
			var had int
			if json.Unmarshal(m[k+"Omitted"], &had) == nil && had > 0 {
				more += had
			}
			m[k+"Omitted"], _ = json.Marshal(more)
			continue
		}
		var sub map[string]json.RawMessage
		if depth > 0 && json.Unmarshal(v, &sub) == nil {
			cutLists(sub, depth-1)
			m[k], _ = json.Marshal(sub)
		}
	}
}

// CutUTF8 is s as valid UTF-8 of at most max bytes, cut on a character
// boundary. Bytes that are not UTF-8 become U+FFFD first, as JSON would
// make them, so the result survives a JSON round trip unchanged and keeps
// its length.
func CutUTF8(s string, max int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) <= max {
		return s
	}
	i := max
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// CapStatusDetail is what a Status detail is published as: cut to
// MaxStatusDetail on a character boundary. Compare and sign it, not the
// uncut text, so a long detail is not published again on every pass and
// never fails the Status check.
func CapStatusDetail(d string) string { return CutUTF8(d, MaxStatusDetail) }

func checkStatus(o *Object, b *StatusBody) error {
	if b.State == "" || len(b.State) > 64 {
		return invalidf("status state")
	}
	if len(b.Detail) > MaxStatusDetail || len(b.Since) > 64 {
		return invalidf("status detail or since too long")
	}
	if b.Subject != "" {
		if _, err := ParseDigest(b.Subject); err != nil {
			return err
		}
	}
	return nil
}

// ParseDistObject decodes and checks one object as a Distribution or a
// bundle carries it: well-formed JSON, one of the distributable kinds in its
// group, no scope, created, uid, owners or reserved annotations, a valid
// spec, and no unknown field anywhere (a bundle is refused, never relayed,
// so it has no reason to carry fields this binary does not know).
func ParseDistObject(raw json.RawMessage) (Object, error) {
	if err := checkJSON(raw); err != nil {
		return Object{}, err
	}
	if _, err := checkDistObject(raw); err != nil {
		return Object{}, err
	}
	var o Object
	if err := decodeLenient(raw, &o); err != nil {
		return Object{}, invalidf("distributed object: %v", err)
	}
	if err := UnknownFields(&o); err != nil {
		return Object{}, err
	}
	return o, nil
}

// DistObjects decodes the inline objects of a Distribution spec, each
// checked as ParseDistObject does.
func DistObjects(spec json.RawMessage) ([]Object, error) {
	var s distributionSpec
	if err := decodeLenient(spec, &s); err != nil {
		return nil, invalidf("Distribution: %v", err)
	}
	out := make([]Object, 0, len(s.Objects))
	for i, raw := range s.Objects {
		o, err := ParseDistObject(raw)
		if err != nil {
			return nil, fmt.Errorf("objects[%d]: %w", i, err)
		}
		out = append(out, o)
	}
	return out, nil
}

// ApplyRank orders an apply: what others refer to first, the policy last.
// A delete runs in the reverse order.
func ApplyRank(kind string) int {
	switch kind {
	case KindExternalProgram:
		return 0
	case KindProgram:
		return 1
	case KindService:
		return 2
	case KindChild:
		return 3
	case KindNode:
		return 4
	case KindNodePolicy:
		return 6
	default:
		return 5
	}
}
