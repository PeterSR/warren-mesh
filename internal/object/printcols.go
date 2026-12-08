package object

import "strings"

// How a kind is named and tabulated on a command line. This is data beside
// the kind definitions, in the way of a CRD's additionalPrinterColumns: the
// CLI renders one generic table from it and has no per-kind code. A future
// describe or edit can use the same data.

// ColumnType says how a column's value is shown.
type ColumnType string

const (
	ColString ColumnType = "string" // a string, number or bool as text
	ColAge    ColumnType = "age"    // a time (RFC 3339 or a version time) as 5m, 3h, 2d
	ColBool   ColumnType = "bool"   // yes or no
	ColCount  ColumnType = "count"  // the length of a list or map
	ColList   ColumnType = "list"   // a list of strings, comma separated
	ColMap    ColumnType = "map"    // a map of strings as k=v, comma separated
)

// PrinterColumn is one column of a kind's table. Path is a dotted path from
// the object's root, ".spec.path" or ".body.state"; a missing value is empty,
// or Default when that is set (a field whose absence means something, such as
// an enabled that is true unless said otherwise).
type PrinterColumn struct {
	Header  string
	Path    string
	Type    ColumnType
	Wide    bool // shown only with -o wide
	Default string
}

// KindPrint is how one kind is named and shown. Names are lower case.
type KindPrint struct {
	Plural   string
	Singular string
	Short    []string
	Columns  []PrinterColumn
}

func col(header, path string, t ColumnType) PrinterColumn {
	return PrinterColumn{Header: header, Path: path, Type: t}
}
func wide(header, path string, t ColumnType) PrinterColumn {
	return PrinterColumn{Header: header, Path: path, Type: t, Wide: true}
}

// withDefault is c showing def where the object has no value.
func withDefault(c PrinterColumn, def string) PrinterColumn { c.Default = def; return c }

var printing = map[string]KindPrint{
	KindProgram: {"programs", "program", []string{"prog"}, []PrinterColumn{
		col("PATH", ".spec.path", ColString), withDefault(col("ENABLED", ".spec.enabled", ColBool), "yes"),
		wide("ARTIFACT", ".spec.artifact", ColString), wide("RESTART", ".spec.restart", ColString), wide("ARGS", ".spec.args", ColCount)}},
	KindExternalProgram: {"externalprograms", "externalprogram", []string{"ext"}, nil},
	KindService: {"services", "service", []string{"svc"}, []PrinterColumn{
		col("PROGRAM", ".spec.program", ColString), col("PROTOCOLS", ".spec.protocols", ColList),
		wide("SERVICENAME", ".spec.serviceName", ColString), wide("INBOUND", ".spec.inbound", ColString)}},
	KindChild: {"children", "child", nil, []PrinterColumn{col("SERVICES", ".spec.services", ColCount)}},
	KindLink: {"links", "link", nil, []PrinterColumn{
		col("PROGRAM", ".spec.program", ColString), wide("PRIORITY", ".spec.priority", ColString)}},
	KindAdmission:  {"admissions", "admission", nil, []PrinterColumn{col("PROGRAM", ".spec.program", ColString), wide("TIMEOUT", ".spec.timeout", ColString)}},
	KindSupervisor: {"supervisors", "supervisor", nil, []PrinterColumn{col("PROGRAM", ".spec.program", ColString)}},
	KindStoreAccess: {"storeaccesses", "storeaccess", []string{"sa"}, []PrinterColumn{
		col("PROGRAM", ".spec.program", ColString), wide("READ", ".spec.read", ColList), wide("WRITE", ".spec.write", ColList)}},
	KindNodePolicy: {"nodepolicies", "nodepolicy", []string{"np"}, []PrinterColumn{
		col("ACCEPT", ".spec.accept", ColCount), withDefault(wide("LISTEN", ".spec.listen", ColBool), "yes"), withDefault(wide("RELAY", ".spec.relay", ColBool), "yes")}},
	KindNode: {"nodes", "node", nil, []PrinterColumn{
		col("LABELS", ".spec.labels", ColMap), wide("LOGLEVEL", ".spec.logLevel", ColString)}},
	KindDistribution: {"distributions", "distribution", []string{"dist"}, []PrinterColumn{
		col("VERSION", ".spec.version", ColString), col("BUNDLES", ".spec.bundles", ColCount),
		col("ROLLOUT", ".spec.rollout", ColString), wide("OBJECTS", ".spec.objects", ColCount)}},
	KindRollout: {"rollouts", "rollout", nil, []PrinterColumn{
		col("DISTRIBUTION", ".spec.distribution", ColString), withDefault(col("PAUSED", ".spec.paused", ColBool), "no"),
		wide("ONFAILURE", ".spec.onFailure", ColString), wide("SKIP", ".spec.skip", ColList)}},
	KindSecret: {"secrets", "secret", nil, []PrinterColumn{
		col("EPOCH", ".spec.epoch", ColString), col("RECIPIENTS", ".spec.recipients", ColCount), wide("PROGRAMS", ".spec.programs", ColList)}},
	KindServiceName: {"servicenames", "servicename", nil, nil},
	KindEndorsement: {"endorsements", "endorsement", nil, []PrinterColumn{
		col("SUBJECT", ".body.subject", ColString), col("CLAIM", ".body.claim", ColString), wide("VALUE", ".body.value", ColString)}},
	KindLeave: {"leaves", "leave", nil, []PrinterColumn{col("INVENTORY", ".body.inventory", ColCount)}},
	KindStatus: {"statuses", "status", nil, []PrinterColumn{
		col("STATE", ".body.state", ColString), col("SINCE", ".body.since", ColAge), wide("DETAIL", ".body.detail", ColString)}},
}

// PrintOf is how a kind is shown; false for a kind that is not registered.
func PrintOf(kind string) (KindPrint, bool) {
	p, ok := printing[kind]
	return p, ok
}

// KindWord is how a kind is written lower case on a command line and in
// `-o name`: its singular, which ResolveKind takes back.
func KindWord(kind string) string {
	if p, ok := printing[kind]; ok {
		return p.Singular
	}
	return strings.ToLower(kind)
}

// ResolveKind finds the kind a command line word names: the kind itself,
// its plural, its singular or a short name, in any case.
func ResolveKind(word string) (string, bool) {
	w := strings.ToLower(word)
	for kind, p := range printing {
		if w == strings.ToLower(kind) || w == p.Plural || w == p.Singular {
			return kind, true
		}
		for _, s := range p.Short {
			if w == s {
				return kind, true
			}
		}
	}
	return "", false
}

// Runnable says that a kind has something running behind it that an operator
// can stop, start and read the logs of, and how the CLI reaches it. The
// runtime verbs (logs, stop, start) read it and name no kind of their own.
// An empty path means the kind does not support that verb.
type Runnable struct {
	// Field is the name of the object in a control request or query.
	Field string
	// Enable is the control endpoint (POST) that stops and starts it, with
	// the request {"node", Field, "enabled"}.
	Enable string
	// LogsRemote is the control endpoint (GET) that reads logs of another
	// node; LogsLocal is the supervisor call for this node's own.
	LogsRemote, LogsLocal string
}

var runnable = map[string]Runnable{
	KindProgram: {Field: "program", Enable: "/v1/control/enabled", LogsRemote: "/v1/control/manage/logs", LogsLocal: "logs"},
}

// RunnableKinds returns the kinds the runtime verbs act on, with how.
func RunnableKinds() map[string]Runnable {
	out := make(map[string]Runnable, len(runnable))
	for k, r := range runnable {
		out[k] = r
	}
	return out
}
