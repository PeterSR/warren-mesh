// Command warren is the Warren node (`warren node run`) and its operator CLI.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/termsafe"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: warren <command> [flags]

  node run                     run the node
  node install [--preset name|file|URL | --bundle file] [--supervisor name|path]
          [--join-file file | --join link:address] [--grant key | --unmanaged]
          [--node name] [--artifacts dir] [--trust-key key] [--sha256 hex]
          [--link-shared <link>=<file>]... [--link-config <link>=<file>]...
          [--print]            print the supervisor's boot entry instead of installing
  node burrow <target> [--via link | --via /abs/plugin [--via-config file]] [--link link]
          [--preset name|file|URL] [--node name] [--unmanaged] [--artifacts dir]
          [--trust-key key] [--sha256 hex] [--link-config <link>=<file>]...
          [--restart]          drop this target's recorded attempt and its invite, start over
  node db rollback [--to snapshot] [--previous]
  logs [program | kind/name] [--node name] [--instance iN] [--since time] [--tail n] [-f]
  dial <address>               open a stream to a service as this node's operator, and
                               connect it to standard input and output. An address is
                               service@node or warren:service@node
  node check-upgrade --db <copy>
                               dry-run a Warren database upgrade
  node journal-info            print the journal format this binary writes
  mesh init [--node name]      start a new mesh with this node
  mesh invite [--node name] [--ttl 15m] [--link name] [--out file]
                               print (or write) a one-time code for a new node; without
                               --link, through the only link that is up and has an address
  mesh join [--join-file file] [--node name]
                               join a mesh (with a code, or through admission plugins)
  status [--node name]         show node state, peers and clock offsets,
                               programs, objects whose deployer lost access
  members                      list the mesh's members
  peers                        list the other members with their local labels
  peers label <node> k=v...    set this node's own labels for a member (none: clear)
  mesh endorse <node> <claim>  endorse a label or ServiceName claim
  mesh endorse <node> <claim> revoke
  apply -f <file> [--node n]   apply the objects in a YAML file ("-": stdin)
  node add <binary> [--node n]
                               apply the template beside a binary (<binary>.warren.yaml,
                               without .exe); existing objects someone else wrote are
                               left alone, and this side's keep what the node changed
                               (docs/link-api.md)
  get [kind [name]] [--node n] [-o wide|json|yaml|name|manifest]
                               show objects (--node "*": every signer's); a kind is
                               written Program, program, programs or prog, and
                               kind/name works too; -o manifest prints them as
                               apply -f takes them back. peers and members are
                               read-only views.
  api-resources                list what get, describe, edit, apply, delete, logs, stop
                               and start take: names, short names and verbs of each
  describe <kind> <name> [--node n]
                               a summary of one object: signer, columns, state, what
                               refers to it and its spec (also: describe peer <name>)
  edit <kind> <name> [--node n]
                               open the object's manifest in $EDITOR (WARREN_EDITOR,
                               VISUAL, EDITOR) and apply what is saved; unchanged is a
                               no-op; a refusal opens it again with the reason on top
  delete <kind> <name> [--node n]
  delete <kind>/<name>... [--node n]
  delete -f <file> [--node n]
  delete --by <key> [--node n] delete everything a key deployed
  delete Distribution <name> --orphan
                               delete a Distribution but keep what it owns
  node gc                      collect unreferenced bundles and artifacts now
  bundle <dir> [--out file] [--key file]
                               build a format 1 bundle from a directory (signed with
                               --key), check it and add it to the artifact store;
                               prints its sha256
  artifact add <file>          add a file to the artifact store; prints its sha256
  preset keygen --out <file>   make a minisign key pair for signing presets; the
                               trust key goes to <file>.pub
  preset build --key <file> <warren.yaml>
                               sign a preset (writes <warren.yaml>.minisig)
  preset build --name name --platform os/arch --artifacts dir --key file
               [--version v] [--out file]
                               build and sign a release preset from binaries
  preset verify [--trust-key k] [--name n --version v --platform p] <warren.yaml>
                               check a preset's signature (<warren.yaml>.minisig)
  preset keys                  list the release keys built into this binary
  bundle verify [--trust-key k] [--name n --version v --platform p] <archive>
                               check a bundle archive's signature (<archive>.minisig)
                               and its contents
  stop|start <program | kind/name> [--node n]
  mesh rollout skip <rollout> <node>
                               let a Rollout of this node continue past a node
                               whose health evidence is missing
  secret create <name> [--for <node>]... [--endorsed <claim>]... [--nodes <json>]
                [--program <p>]... [--from-file <value>=<path>]...
                               create or change one of this node's Secrets: values
                               come from files ("-": stdin), never from argv; without
                               --from-file the current values stay
  secret reveal <name> [value] [--from <node>] [--raw]
                               decrypt a Secret this node created or was sealed;
                               with a value name, print that value raw (to a pipe;
                               to a terminal only with --raw)
  node uninstall --mesh M [--force] [--no-backup] [--dry-run]
                               the inverse of install: the supervisor stops this mesh's
                               programs and Warren and removes its boot entry, then the
                               state, runtime directory and artifact refs of the mesh go,
                               with the binaries only it used. Other meshes are untouched.
                               Needs --mesh or WARREN_MESH, and acts only on the install
                               whose ID and state path match; refused while a supervisor
                               switch is open or Warren still runs.
                               The state is archived first (to <state base>/<mesh>-uninstalled-
                               <time>.tar.gz, beside the mesh's state directory; it holds
                               the node's private key) unless --no-backup. Refused while
                               this node is still a member of a mesh with other members,
                               which would keep a dead member:
                               run "warren mesh leave" first, or --force. Safe to repeat: a
                               retry after a failure finishes the job. --dry-run prints
                               what would be stopped, archived and removed, and changes
                               nothing
  mesh leave                   leave the mesh: publish the departure and, once a
                               peer acknowledged it, stop every program and wipe
                               this node's key and state
  node clock reset             set the clock floor to the wall time
  version

Output: commands that show an answer print text, and take -o text|wide|json|yaml|name
(also --output) and --no-headers. Scripts read -o json.

With --node the change is sent to that member as signed requests, in order,
and each waits for the member's decision.

Several meshes can run on one host: each has its own state, runtime directory,
supervisor entry and link ports. Install the second with --mesh <name>; links
that listen read their port from their Link's shared section, which
--link-shared <link>=<file> sets at install (a file holding the object); this
node's own Link values go in --link-config <link>=<file>, which burrow takes too
for the target (a second mesh's WireGuard listenPort, for example).

Common flags: --mesh (or WARREN_MESH; default: the only mesh here, else "default"),
              --runtime-dir and --state-dir override the base directories
`)
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

// defaults are the base directories; each mesh has a subdirectory in both.
func defaults() (runtime, state string) {
	dirs, _ := platform.DefaultDirs()
	runtime, state = dirs.Runtime, dirs.State
	if v := os.Getenv("WARREN_RUNTIME_DIR"); v != "" {
		runtime = v
	}
	if v := os.Getenv("WARREN_STATE_DIR"); v != "" {
		state = v
	}
	return
}

// DefaultMesh is the local mesh name used when nothing names one.
const DefaultMesh = "default"

// meshesHere lists the meshes with state under stateBase: directories named
// like a mesh (symlinks are not followed) that hold a node key, a supervisor
// seed or an install record.
func meshesHere(stateBase string) []string {
	var found []string
	ents, _ := os.ReadDir(stateBase)
	for _, e := range ents {
		if !e.IsDir() || !object.ValidLocalMeshName(e.Name()) {
			continue
		}
		for _, f := range []string{"node.key", "seed.yaml", "install.json"} {
			if _, err := os.Lstat(filepath.Join(stateBase, e.Name(), f)); err == nil {
				found = append(found, e.Name())
				break
			}
		}
	}
	return found
}

// pickMesh selects the mesh: --mesh, then WARREN_MESH, then the only mesh
// with state here, then DefaultMesh when there is none. With several meshes
// and no choice it fails and names them.
func pickMesh(flagValue, stateBase string) (string, error) {
	name := flagValue
	if name == "" {
		name = os.Getenv("WARREN_MESH")
	}
	if name == "" {
		found := meshesHere(stateBase)
		switch len(found) {
		case 0:
			name = DefaultMesh
		case 1:
			name = found[0]
		default:
			return "", fmt.Errorf("several meshes here (%s): pass --mesh or set WARREN_MESH", strings.Join(found, ", "))
		}
	}
	if !object.ValidLocalMeshName(name) {
		return "", fmt.Errorf("mesh name %q is not a lower case DNS label of at most %d bytes (and not lib, con, prn, aux, nul, com1-9 or lpt1-9)", name, object.MaxLocalMeshName)
	}
	return name, nil
}

// Global flags may stand before the command as well as after it. Those with a
// value are in globalValueFlags, the rest are booleans.
var (
	globalValueFlags = map[string]bool{"mesh": true, "node": true, "runtime-dir": true, "state-dir": true}
	globalBoolFlags  = map[string]bool{"debug": true}
)

// splitGlobalFlags takes the global flags that precede the command off args
// (`warren --mesh x status`), and returns the rest, command first, and those
// flags, to be parsed into the command's flag set before its own arguments.
// A flag given twice with different values, before and after the command or
// both before it, is an error. Another flag before the command is an error
// too, except -h and --help, which show help whatever else is there.
func splitGlobalFlags(args []string) (rest, lead []string, err error) {
	i := 0
	for i < len(args) {
		arg := args[i]
		name := strings.TrimLeft(arg, "-")
		if len(name) == len(arg) || len(arg)-len(name) > 2 || name == "" {
			break
		}
		if name == "h" || name == "help" {
			return []string{arg}, nil, nil
		}
		name, _, hasValue := strings.Cut(name, "=")
		switch {
		case globalBoolFlags[name], globalValueFlags[name] && hasValue:
			lead = append(lead, arg)
			i++
		case globalValueFlags[name] && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-"):
			lead = append(lead, arg, args[i+1])
			i += 2
		case globalValueFlags[name]:
			return nil, nil, fmt.Errorf("flag %s needs a value", arg)
		default:
			if wantsHelp(args[i+1:]) {
				return []string{"--help"}, nil, nil
			}
			return nil, nil, fmt.Errorf("flag %s comes before the command; only --mesh, --node, --runtime-dir, --state-dir and --debug may, put it after the command", arg)
		}
	}
	if i >= len(args) || args[i] == "--" {
		// Only flags: no command, which is usage.
		return nil, lead, nil
	}
	if len(lead) == 0 {
		return args, nil, nil
	}
	rest = args[i:]
	if err := checkGlobals(lead, rest[1:]); err != nil {
		return nil, nil, err
	}
	return rest, lead, nil
}

// wantsHelp reports whether -h or --help comes up among the leading flags
// (before the command word or a "--"): help wins over a flag that is wrong.
func wantsHelp(args []string) bool {
	for _, a := range args {
		if a == "-h" || a == "--help" || a == "-help" {
			return true
		}
		if !strings.HasPrefix(a, "-") || a == "--" {
			return false
		}
	}
	return false
}

// globalValues reads the global flags out of args, as name to value (a
// boolean without a value is "true").
func globalValues(args []string) (vals map[string]string, conflict error) {
	vals = map[string]string{}
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			break // what follows is arguments, not flags
		}
		name := strings.TrimLeft(args[i], "-")
		if len(name) == len(args[i]) || len(args[i])-len(name) > 2 {
			continue
		}
		name, v, hasValue := strings.Cut(name, "=")
		switch {
		case globalBoolFlags[name]:
			if !hasValue {
				v = "true"
			}
		case globalValueFlags[name]:
			if !hasValue && i+1 < len(args) {
				v = args[i+1]
				i++
			}
		default:
			continue
		}
		if prev, ok := vals[name]; ok && prev != v {
			return nil, fmt.Errorf("--%s is given twice, as %q and as %q", name, prev, v)
		}
		vals[name] = v
	}
	return vals, nil
}

func checkGlobals(lead, rest []string) error {
	before, err := globalValues(lead)
	if err != nil {
		return err
	}
	after, err := globalValues(rest)
	if err != nil {
		return err
	}
	for name, v := range before {
		if w, ok := after[name]; ok && w != v {
			return fmt.Errorf("--%s is given twice, before the command as %q and after it as %q", name, v, w)
		}
	}
	return nil
}

func main() {
	argv, leadFlags, err := splitGlobalFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(termErr(), "warren:", err)
		os.Exit(2)
	}
	if len(argv) < 1 {
		usage(termErr())
		os.Exit(2)
	}
	if argv[0] == "-h" || argv[0] == "--help" || argv[0] == "help" {
		usage(termOut())
		return
	}
	cmd, args, err := resolveCommand(argv)
	if err != nil {
		fmt.Fprintln(termErr(), "warren:", err)
		os.Exit(2)
	}
	if cmd == "group help" {
		fmt.Fprint(termOut(), groupUsage(args[0]))
		return
	}
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	rt, st := defaults()
	runtime := fs.String("runtime-dir", rt, "")
	state := fs.String("state-dir", st, "")
	meshFlag := fs.String("mesh", "", "")
	node := fs.String("node", "", "")
	ttl := fs.String("ttl", "15m", "")
	link := fs.String("link", "", "")
	var file *string
	var follow *bool
	if cmd == "logs" {
		follow = fs.Bool("f", false, "follow logs")
	} else {
		file = fs.String("f", "", "manifest file")
	}
	supervisorExe := fs.String("supervisor", "", "supervisor binary")
	presetSource := fs.String("preset", "", "preset name, file or HTTPS URL")
	bundleSource := fs.String("bundle", "", "signed bundle archive")
	artifactDir := fs.String("artifacts", "", "local artifact directory")
	sha256Pin := fs.String("sha256", "", "expected SHA256")
	joinFile := fs.String("join-file", "", "invite file (or - for stdin)")
	joinAddress := fs.String("join", "", "link:address for admission-based join")
	grant := fs.String("grant", "", "full member key to grant management")
	unmanaged := fs.Bool("unmanaged", false, "start with no remote management grants")
	burrowNonce := fs.String("burrow-nonce", "", "install: the nonce of the burrow run to prove this node's key to")
	burrowTarget := fs.String("burrow-target", "", "install: the burrow target, base64url")
	burrowInviter := fs.String("burrow-inviter", "", "install: the burrowing node's key")
	restart := fs.Bool("restart", false, "burrow: drop the recorded attempt for the target and start over")
	via := fs.String("via", "", "bootstrap link name or absolute executable path")
	viaConfig := fs.String("via-config", "", "burrow: config file (JSON or YAML) served to the temporary link of an absolute --via")
	var linkConfigs, linkShared multi
	fs.Var(&linkConfigs, "link-config", "install, burrow: <link>=<file> replaces a Link's config (this node's own values; burrow sends it to the target)")
	fs.Var(&linkShared, "link-shared", "install: <link>=<file> replaces a Link's shared section (values every node of the mesh carries; burrow copies the sponsor's)")
	printInstall := fs.Bool("print", false, "print supervisor boot entry")
	dbCopy := fs.String("db", "", "database copy")
	journalCopy := fs.String("journal", "", "journal copy for compatibility check")
	oldJournal := fs.String("old-journal", "", "journal-info of the binary being replaced")
	readOnly := fs.Bool("read-only", false, "check replay at the snapshot schema")
	snapshot := fs.String("to", "", "snapshot ID")
	previous := fs.Bool("previous", false, "use the previous Warren binary")
	instance := fs.String("instance", "", "log instance")
	since := fs.String("since", "", "log timestamp")
	tail := fs.Int("tail", 100, "log lines to show")

	var secretTo, secretEndorsed, secretPrograms, secretFiles multi
	fs.Var(&secretTo, "for", "member name or key a Secret selects")
	fs.Var(&secretEndorsed, "endorsed", "claim a Secret selects")
	fs.Var(&secretPrograms, "program", "program a Secret is delivered to")
	fs.Var(&secretFiles, "from-file", "Secret value as name=path")
	secretNodes := fs.String("nodes", "", "Secret node selectors as JSON")
	secretFrom := fs.String("from", "", "creator of a Secret")
	secretRaw := fs.Bool("raw", false, "secret reveal: write a value raw even to a terminal")
	by := fs.String("by", "", "")
	orphan := fs.Bool("orphan", false, "keep what a deleted Distribution owns")
	output := fs.String("out", "", "output file")
	keyFile := fs.String("key", "", "minisign private key file")
	var trustKeys multi
	fs.Var(&trustKeys, "trust-key", "a key presets may be signed by")
	presetName := fs.String("name", "", "")
	presetVersion := fs.String("version", "", "")
	presetPlatform := fs.String("platform", "", "")
	outMode := fs.String("o", modeText, "")
	fs.StringVar(outMode, "output", modeText, "")
	noHeaders := fs.Bool("no-headers", false, "do not print table column headers")
	force := fs.Bool("force", false, "uninstall: do not refuse a node that is still in a mesh")
	noBackup := fs.Bool("no-backup", false, "uninstall: do not archive the state first")
	dryRun := fs.Bool("dry-run", false, "uninstall: print what would be done and change nothing")
	debug := fs.Bool("debug", false, "")
	// The global flags given before the command, then the rest: a flag given
	// again after the command overrides (the two agree, see splitGlobalFlags).
	_ = fs.Parse(leadFlags)
	// Flags may come after positional arguments.
	var pos []string
	// What follows a bare "--" is positional, flags included.
	var afterDashes []string
	if i := slices.Index(args, "--"); i >= 0 {
		args, afterDashes = args[:i], args[i+1:]
	}
	for len(args) > 0 {
		_ = fs.Parse(args)
		args = fs.Args()
		if len(args) > 0 {
			pos = append(pos, args[0])
			args = args[1:]
		}
	}
	pos = append(pos, afterDashes...)
	// The output flags are checked once, before anything is read or sent.
	outGiven, headersGiven := false, false
	fs.Visit(func(f *flag.Flag) {
		outGiven = outGiven || f.Name == "o" || f.Name == "output"
		headersGiven = headersGiven || (f.Name == "no-headers" && *noHeaders)
	})
	if mkView, ok := views[cmd]; ok {
		view := mkView(viewArgs{pos: pos})
		if err := view.check(cmd, *outMode); err != nil {
			die(err)
		}
		if err := view.checkHeaders(cmd, *outMode, *noHeaders); err != nil {
			die(err)
		}
		// get of a view is shown by that view, with its modes.
		if cmd == "get" {
			if r, _, err := resourceArgs(pos, verbGet); err == nil && r.isView() {
				if err := views[r.View](viewArgs{}).check(r.View, *outMode); err != nil {
					die(err)
				}
				if err := views[r.View](viewArgs{}).checkHeaders(r.View, *outMode, *noHeaders); err != nil {
					die(err)
				}
			}
		}
		if cmd == "secret reveal" && len(pos) == 2 && (outGiven || headersGiven) {
			die(errors.New("secret reveal with a value name writes the value raw: -o and --no-headers do not apply"))
		}
		if cmd == "invite" && *output != "" && (outGiven || headersGiven) {
			die(errors.New("invite --out writes the code to a file: -o and --no-headers do not apply"))
		}
	} else if outGiven || headersGiven {
		die(fmt.Errorf("-o and --no-headers are not available for %s", cmd))
	}
	if err := checkNoArgs(cmd, pos); err != nil {
		fmt.Fprintln(termErr(), "warren:", err)
		os.Exit(2)
	}
	// The words of describe and edit are checked before anything is looked
	// up, the mesh included.
	var objRes resource
	var objName string
	if cmd == "describe" || cmd == "edit" {
		var err error
		if objRes, objName, err = objectWords(cmd, pos, *node); err != nil {
			die(err)
		}
	}
	if cmd == "api-resources" {
		if err := runAPIResources(termOut()); err != nil {
			die(err)
		}
		return
	}
	if cmd == "version" {
		(&client{out: outputOpts{mode: *outMode, noHeaders: *noHeaders}}).render("version", viewArgs{}, versionJSON())
		return
	}
	var offStore *artifact.Store
	if cmd == "artifact add" || cmd == "bundle" {
		var note string
		var err error
		offStore, note, err = offlineStore(*meshFlag, *state)
		if err != nil {
			die(err)
		}
		if note != "" {
			fmt.Fprintln(termErr(), note)
		}
	}
	if handled := offline(cmd, pos, offlineFlags{store: offStore, out: *output, key: *keyFile, trust: trustKeys, artifacts: *artifactDir,
		want: bundle.Want{Name: *presetName, Version: *presetVersion, Platform: *presetPlatform}}); handled {
		return
	}
	if cmd == "journal-info" {
		raw, err := json.Marshal(store.CurrentJournal())
		if err != nil {
			die(err)
		}
		outln(string(raw))
		return
	}
	if cmd == "check-upgrade" {
		if len(pos) != 0 || *dbCopy == "" {
			die(fmt.Errorf("check-upgrade requires --db <copy>"))
		}
		if *oldJournal != "" {
			var info store.JournalInfo
			if err := json.Unmarshal([]byte(*oldJournal), &info); err != nil {
				die(fmt.Errorf("invalid --old-journal: %w", err))
			}
			if err := store.CheckJournalCompat(info); err != nil {
				die(err)
			}
		}
		testFault(filepath.Dir(*dbCopy), "check")
		if err := store.CheckUpgrade(*dbCopy, *journalCopy, *readOnly, buildStoreOptions().Migrations); err != nil {
			die(err)
		}
		return
	}
	var seed *supervisor.Seed
	if cmd == "run" && os.Getenv("WARREN_SEED") != "" {
		seedPath := os.Getenv("WARREN_SEED")
		s, err := supervisor.ReadSeed(seedPath)
		if err != nil {
			die(err)
		}
		if filepath.Clean(seedPath) != supervisor.SeedPath(s.StateDir) {
			die(fmt.Errorf("WARREN_SEED must name the installed seed"))
		}
		if *meshFlag != "" && *meshFlag != s.Mesh {
			die(fmt.Errorf("mesh differs from seed"))
		}
		*meshFlag = s.Mesh
		seed = &s
	}
	if cmd == "uninstall" && *meshFlag == "" && os.Getenv("WARREN_MESH") == "" {
		die(errors.New("uninstall needs --mesh <name> (or WARREN_MESH): it is not done to a mesh picked for you"))
	}
	mesh, err := pickMesh(*meshFlag, *state)
	if err != nil {
		die(err)
	}
	runtimeDir, stateDir := filepath.Join(*runtime, mesh), filepath.Join(*state, mesh)
	if seed != nil {
		runtimeDir, stateDir = seed.RuntimeDir, seed.StateDir
	} else {
		runtimeDir, err = filepath.Abs(runtimeDir)
		if err != nil {
			die(err)
		}
		stateDir, err = filepath.Abs(stateDir)
		if err != nil {
			die(err)
		}
	}
	if seed == nil && cmd != "install" && cmd != "burrow" && cmd != "run" && cmd != "uninstall" {
		if _, err := os.Lstat(stateDir); errors.Is(err, os.ErrNotExist) {
			msg := fmt.Sprintf("no mesh %q on this host", mesh)
			if here := meshesHere(*state); len(here) > 0 {
				msg += " (meshes here: " + strings.Join(here, ", ") + ")"
			}
			die(errors.New(msg))
		}
	}
	ctl := &client{sock: filepath.Join(runtimeDir, "control.sock"), out: outputOpts{mode: *outMode, noHeaders: *noHeaders}}
	switch cmd {
	case "install", "burrow":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		// Before anything is recorded: a runtime base someone else made
		// would be handed to the supervisor in the seed.
		if err := fsutil.CheckPrivateRuntime(runtimeDir); err != nil {
			die(err)
		}
		lib := libDir()
		if os.Getenv("WARREN_LIB_DIR") == "" {
			if installed, err := supervisor.ReadSeed(supervisor.SeedPath(stateDir)); err == nil && installed.LibDir != "" {
				lib = installed.LibDir
			}
		}
		opt := daemon.InstallOptions{Mesh: mesh, StateDir: stateDir, RuntimeDir: runtimeDir, LibDir: lib,
			Supervisor: *supervisorExe, Print: *printInstall}
		if cmd == "install" {
			if len(pos) != 0 {
				die(errors.New("install takes flags only"))
			}
			opt.Warren, err = os.Executable()
			if err != nil {
				die(err)
			}
			if *viaConfig != "" {
				die(errors.New("--via-config is for burrow"))
			}
			installLinks, perr := parseLinkSections("--link-config", linkConfigs)
			if perr != nil {
				die(perr)
			}
			installShared, perr := parseLinkSections("--link-shared", linkShared)
			if perr != nil {
				die(perr)
			}
			err = install(ctx, opt, installFlags{Preset: *presetSource, Bundle: *bundleSource, SHA256: *sha256Pin, Artifacts: *artifactDir,
				Node: *node, JoinFile: *joinFile, Join: *joinAddress, Grant: *grant, Trust: trustKeys, Unmanaged: *unmanaged, LinkConfigs: installLinks, LinkShared: installShared,
				Proof: burrowProofArgs{Nonce: *burrowNonce, Target: *burrowTarget, Inviter: *burrowInviter}}, ctl)
		} else {
			if len(pos) != 1 {
				die(errors.New("burrow needs one target"))
			}
			if len(linkShared) > 0 {
				die(errors.New("burrow takes no --link-shared: it copies this node's own Links' shared sections to the target, so every node of the mesh carries the same; --link-config sets the target's own values"))
			}
			burrowLinks, perr := parseLinkSections("--link-config", linkConfigs)
			if perr != nil {
				die(perr)
			}
			if *viaConfig != "" && !filepath.IsAbs(*via) {
				die(errors.New("--via-config needs --via with an absolute path to a plugin executable"))
			}
			err = burrow(ctx, ctl, opt, pos[0], burrowFlags{Via: *via, Link: *link, Preset: *presetSource, SHA256: *sha256Pin,
				Artifacts: *artifactDir, Node: *node, Trust: trustKeys, Unmanaged: *unmanaged, ViaConfig: *viaConfig, Restart: *restart, LinkConfigs: burrowLinks})
		}
		if err != nil {
			die(err)
		}
	case "uninstall":
		if len(pos) != 0 || *node != "" {
			die(errors.New("uninstall is local and takes flags only"))
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := uninstallPlanned(ctx, ctl, mesh, stateDir, runtimeDir, *force, !*noBackup, *dryRun); err != nil {
			die(err)
		}
	case "db rollback":
		if len(pos) != 0 || *node != "" {
			die(fmt.Errorf("db rollback is local and takes flags only"))
		}
		c := installedSupervisor(stateDir, runtimeDir)
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := c.Do(ctx, http.MethodPost, "rollback", supervisor.Rollback{Snapshot: *snapshot, Previous: *previous}, nil); err != nil {
			die(err)
		}
	case "logs":
		if len(pos) > 1 {
			die(fmt.Errorf("logs takes at most one object"))
		}
		q := url.Values{"tail": {strconv.Itoa(*tail)}, "since": {*since}, "instance": {*instance}}
		// With no name the logs are everything's: any runnable kind's
		// paths reach them, the first by name is used.
		logsOf := firstRunnable()
		if len(pos) == 1 {
			var name string
			var err error
			if logsOf, name, err = resolveRunnable(ctl, pos[0], *node, verbLogs); err != nil {
				die(err)
			}
			q.Set(logsOf.Field, name)
		}
		if err := logsReachable(logsOf, *node); err != nil {
			die(err)
		}
		if *follow {
			q.Set("follow", "true")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		var res *http.Response
		if *node != "" {
			q.Set("node", *node)
			res, err = ctl.open(ctx, http.MethodGet, logsOf.LogsRemote+"?"+q.Encode(), nil) // output:ok the log stream is copied through newSanitizedWriter, which cleans it
		} else {
			c := installedSupervisor(stateDir, runtimeDir)
			defer c.Close()
			res, err = c.Open(ctx, http.MethodGet, logsOf.LogsLocal+"?"+q.Encode(), nil)
		}
		if err != nil {
			die(err)
		}
		defer res.Body.Close()
		// A remote host's log bytes are data, not terminal commands.
		out := newSanitizedWriter(termOut())
		if _, err := io.Copy(out, res.Body); err != nil && ctx.Err() == nil {
			die(err)
		}
	case "dial":
		if len(pos) != 1 {
			die(errors.New("dial needs one address: service@node or warren:service@node"))
		}
		if *node != "" {
			die(errors.New("dial takes no --node: the address names the node"))
		}
		conn, err := dialService(context.Background(), ctl, pos[0])
		if err != nil {
			die(err)
		}
		if err := pipeStream(conn, os.Stdin, dialOut()); err != nil {
			die(err)
		}
	case "run":
		level := &slog.LevelVar{}
		if *debug {
			level.Set(slog.LevelDebug)
		}
		if seed != nil && seed.LogLevel != "" && !*debug {
			if err := level.UnmarshalText([]byte(seed.LogLevel)); err != nil {
				die(err)
			}
		}
		log := slog.New(slog.NewTextHandler(termErr(), &slog.HandlerOptions{Level: level}))
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		if err := daemon.CheckRuntime(filepath.Dir(runtimeDir), mesh); err != nil {
			die(err)
		}
		// The directory above the mesh's may be a /tmp fallback that someone
		// else made first, with or without a supervisor.
		if err := fsutil.MkdirPrivateRuntime(runtimeDir); err != nil {
			die(err)
		}
		lib := libDir()
		if seed != nil && seed.LibDir != "" {
			lib = seed.LibDir
		}
		cfg := daemon.Config{Mesh: mesh, StateDir: stateDir, RuntimeDir: runtimeDir, Log: log, Seed: seed, LibDir: lib,
			Launch: os.Getenv("WARREN_LAUNCH"), Store: buildStoreOptions(), EnableTestUpgrade: testUpgradeEnabled,
			TestUpgradeFault: func(point string) { testFault(stateDir, point) }}
		if seed != nil {
			if sock := os.Getenv("WARREN_SUPERVISOR_SOCK"); sock != "" {
				if sock != filepath.Join(runtimeDir, "supervisor.sock") {
					die(fmt.Errorf("supervisor socket differs from seed"))
				}
			} else {
				f := os.NewFile(3, "supervisor")
				if f == nil {
					die(fmt.Errorf("missing supervisor descriptor"))
				}
				conn, err := net.FileConn(f) // fsutil:ok guarded on the next line, as every unix connection is
				_ = f.Close()
				if err != nil {
					die(fmt.Errorf("supervisor descriptor: %w", err))
				}
				conn = handover.Guard(conn)
				defer conn.Close()
				cfg.SupervisorConn = conn
			}
		}
		if !*debug {
			cfg.Level = level
		}
		if err := daemon.Run(ctx, cfg); err != nil {
			die(err)
		}
	case "init":
		if len(pos) != 0 {
			die(fmt.Errorf("init takes no argument: the local mesh name is --mesh, the mesh id is made by init"))
		}
		ctl.show("init", viewArgs{}, "POST", "/v1/control/init", map[string]string{"node": *node})
	case "invite":
		var res struct{ Code string }
		ictx, icancel := context.WithTimeout(context.Background(), 6*time.Minute)
		err := ctl.call(ictx, "POST", "/v1/control/invites", map[string]string{"node": *node, "ttl": *ttl, "link": *link}, &res) // output:ok the code is shown by the invite view (or written to --out) below
		icancel()
		if err != nil {
			var refusal *upgrade.Error
			hint := errors.As(err, &refusal) && refusal.Code == "link-choice"
			err = explain(err)
			if hint {
				err = fmt.Errorf("%w (pass --link)", err)
			}
			die(err)
		}
		if *output != "" {
			if err := fsutil.WriteAtomic(*output, []byte(res.Code+"\n"), 0600); err != nil {
				die(err)
			}
			return
		}
		raw, _ := json.Marshal(map[string]string{"code": res.Code})
		ctl.render("invite", viewArgs{}, raw)
	case "join":
		if len(pos) != 0 {
			die(errors.New("join accepts invites through --join-file"))
		}
		body := map[string]any{"node": *node}
		if *joinFile != "" {
			raw, err := readSmallFile(*joinFile, 4096)
			if err != nil {
				die(err)
			}
			body["code"], body["keepRoute"] = strings.TrimSpace(string(raw)), true
		}
		ctl.show("join", viewArgs{}, "POST", "/v1/control/join", body)
	case "status":
		if *node == "" {
			ctl.show("status", viewArgs{}, "GET", "/v1/control/status", nil)
		} else {
			ctl.show("status", viewArgs{}, "GET", "/v1/control/manage/status?node="+url.QueryEscape(*node), nil)
		}
	case "members":
		ctl.show("members", viewArgs{}, "GET", "/v1/control/members", nil)
	case "peers":
		ctl.show("peers", viewArgs{}, "GET", "/v1/control/peers", nil)
	case "peers label":
		if len(pos) < 1 {
			die(fmt.Errorf("peers label needs the member (name or key) and its labels"))
		}
		labels := map[string]string{}
		for _, l := range pos[1:] {
			k, v, ok := strings.Cut(l, "=")
			if !ok {
				die(fmt.Errorf("label %q is not k=v", l))
			}
			labels[k] = v
		}
		ctl.show("peers label", viewArgs{pos: pos}, "PUT", "/v1/control/peers/"+url.PathEscape(pos[0])+"/labels", map[string]any{"labels": labels})
	case "leave":
		ctl.show("leave", viewArgs{}, "POST", "/v1/control/leave", nil)
	case "clock reset":
		ctl.show("clock reset", viewArgs{}, "POST", "/v1/control/clock/reset", nil)
	case "rollout skip":
		if len(pos) != 2 {
			die(fmt.Errorf("rollout skip needs the Rollout and the node to skip"))
		}
		ctl.show("rollout skip", viewArgs{pos: pos}, "POST", "/v1/control/rollout/skip", map[string]any{"rollout": pos[0], "node": pos[1]})
	case "endorse":
		if len(pos) < 2 || len(pos) > 3 || (len(pos) == 3 && pos[2] != "revoke") {
			die(fmt.Errorf("endorse needs a node and a claim, optionally followed by revoke"))
		}
		ctl.show("endorse", viewArgs{pos: pos}, "POST", "/v1/control/endorse", map[string]any{"subject": pos[0], "claim": pos[1], "revoke": len(pos) == 3})
	case "apply":
		if err := checkTargetNode(cmd, *node); err != nil {
			die(err)
		}
		if *file == "" {
			die(fmt.Errorf("apply needs -f <file> (\"-\" for stdin)"))
		}
		objs, err := readManifests(*file, "")
		if err != nil {
			die(err)
		}
		warnSelectors(objs)
		ctl.change("apply", "/v1/control/apply", map[string]any{"node": *node, "objects": objs})
	case "add":
		if len(pos) != 1 {
			die(fmt.Errorf("add needs the binary"))
		}
		if err := checkTargetNode(cmd, *node); err != nil {
			die(err)
		}
		exe, err := filepath.Abs(pos[0])
		if err != nil {
			die(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
		err = runAdd(ctx, ctl, *node, exe, termOut(), termErr())
		cancel()
		if err != nil {
			die(err)
		}
	case "get":
		// programs, program, prog, Program and program/name all name the kind.
		res, name, err := resourceArgs(pos, verbGet)
		if err != nil {
			die(err)
		}
		if res.isView() {
			if *node != "" {
				die(fmt.Errorf("%s is what this node sees: --node does not apply", res.Name))
			}
			if name != "" {
				die(fmt.Errorf("get %s takes no name: describe %s <name> shows one", res.Singular, res.Singular))
			}
			ctl.show(res.View, viewArgs{}, "GET", res.Endpoint, nil)
			return
		}
		q := url.Values{}
		if res.Name != "" {
			q.Set("kind", res.Name)
		}
		if name != "" {
			q.Set("name", name)
		}
		if *node != "" {
			q.Set("node", *node)
		}
		ctl.show("get", viewArgs{pos: pos, nodes: ctl.memberNames}, "GET", "/v1/control/objects?"+q.Encode(), nil)
	case "describe", "edit":
		if cmd == "describe" {
			err = runDescribe(ctl, termOut(), objRes.Name, objName, *node)
		} else {
			err = runEdit(ctl, termOut(), objRes.Name, objName, *node)
		}
		if err != nil {
			die(err)
		}
	case "delete":
		req := map[string]any{"node": *node}
		switch {
		case *by != "":
			req["by"] = *by
		case *file != "":
			objs, err := readManifests(*file, "")
			if err != nil {
				die(err)
			}
			var refs []map[string]string
			for _, o := range objs {
				refs = append(refs, map[string]string{"kind": o.Kind, "name": o.Metadata.Name})
			}
			req["objects"] = refs
		case len(pos) > 0:
			refs, err := deleteRefs(pos)
			if err != nil {
				die(err)
			}
			req["objects"] = refs
		default:
			die(fmt.Errorf("delete needs <kind> <name>, <kind>/<name>..., -f <file> or --by <key>"))
		}
		if *orphan {
			req["orphan"] = true
		}
		ctl.change("delete", "/v1/control/delete", req)
	case "gc":
		ctl.show("gc", viewArgs{}, "POST", "/v1/control/gc", nil)
	case "secret create":
		if len(pos) != 1 {
			die(fmt.Errorf("secret create needs the Secret's name"))
		}
		req := map[string]any{"name": pos[0], "to": []string(secretTo), "endorsed": []string(secretEndorsed)}
		if *secretNodes != "" {
			req["nodes"] = json.RawMessage(*secretNodes)
		}
		if len(secretPrograms) > 0 {
			req["programs"] = []string(secretPrograms)
		}
		if len(secretFiles) > 0 {
			data, err := readSecretFiles(secretFiles)
			if err != nil {
				die(err)
			}
			req["data"] = data
		}
		ctl.change("secret create", "/v1/control/secrets", req)
	case "secret reveal":
		if len(pos) < 1 || len(pos) > 2 {
			die(fmt.Errorf("secret reveal needs the Secret's name and optionally one value name"))
		}
		var res struct {
			Name, From, Epoch string
			Data              map[string][]byte
		}
		ctl.do("POST", "/v1/control/secrets/reveal", map[string]string{"name": pos[0], "from": *secretFrom}, &res) // output:ok a value name is written raw by rawOut, by design and guarded (docs/secrets.md); the rest is shown by the reveal view
		if len(pos) == 2 {
			v, ok := res.Data[pos[1]]
			if !ok {
				die(fmt.Errorf("the Secret %s has no value %q", pos[0], pos[1]))
			}
			// One value is raw on purpose: it is meant to be piped and
			// must come out byte for byte (docs/secrets.md).
			if err := writeRevealed(rawOut(), v, pos[0], pos[1], *secretRaw, stdoutIsTerminal()); err != nil {
				die(err)
			}
			return
		}
		ctl.render("secret reveal", viewArgs{}, revealJSON(res.Name, res.From, res.Epoch, res.Data))
	case "stop", "start":
		if len(pos) == 0 {
			die(fmt.Errorf("%s needs what to %s", cmd, cmd))
		}
		if len(pos) > 1 {
			die(fmt.Errorf("%s takes one name", cmd))
		}
		r, name, err := resolveRunnable(ctl, pos[0], *node, verb(cmd))
		if err != nil {
			die(err)
		}
		if r.Enable == "" {
			die(fmt.Errorf("%s does not apply to that", cmd))
		}
		ctl.change(cmd, r.Enable, map[string]any{"node": *node, r.Field: name, "enabled": cmd == "start"})
	default:
		usage(termErr())
		os.Exit(2)
	}
}

func die(err error) {
	fmt.Fprintln(termErr(), fatalText(err))
	os.Exit(1)
}

// fatalText is an error as shown on the terminal. Errors can carry text
// from a remote host (a refusal's detail), so it is cleaned of control and
// format characters and kept on one line: remote text must not forge a line
// that looks like Warren's own.
func fatalText(err error) string { return termsafe.Line("warren: " + err.Error()) }

type client struct {
	sock string
	out  outputOpts
	w    io.Writer // standard output, cleaned, when nil
}

func (c *client) open(ctx context.Context, method, path string, body any) (*http.Response, error) {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		if err := checkControlDir(c.sock); err != nil {
			return nil, err
		}
		return fsutil.DialUnix(ctx, nil, c.sock)
	}, DisableKeepAlives: true, ResponseHeaderTimeout: 6 * time.Minute}
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://warren"+path, r)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		defer res.Body.Close()
		return nil, upgrade.ReadError(res)
	}
	return res, nil
}

func (c *client) call(ctx context.Context, method, path string, body, out any) error {
	res, err := c.open(ctx, method, path, body) // output:ok the transport of the layer: call and logs read through it
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if out == nil {
		_, err := io.Copy(io.Discard, res.Body)
		return err
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(out)
}

func (c *client) do(method, path string, body, out any) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	if err := c.call(ctx, method, path, body, out); err != nil { // output:ok the transport of the layer: show and the commands that read for their own logic call it
		die(explain(err))
	}
}

// explain words a failed control call for the operator.
func explain(err error) error {
	var refusal *upgrade.Error
	if errors.As(err, &refusal) {
		return fmt.Errorf("%s: %s", refusal.Code, refusal.Detail)
	}
	var dial *net.OpError
	if errors.As(err, &dial) {
		return fmt.Errorf("is warren running? %w", err)
	}
	return err
}

// checkControlDir refuses to talk to a control socket whose directory, or
// the base directory above it, is not private to this user: someone else
// could have put a socket there, or swapped the directory. A directory that
// is not there is left to the dial to report.
func checkControlDir(sock string) error {
	if err := fsutil.CheckPrivateRuntime(filepath.Dir(sock)); err != nil {
		return fmt.Errorf("refusing to use the control socket %s: %w", sock, err)
	}
	return nil
}

func installedSupervisor(stateDir, runtimeDir string) *supervisor.Client {
	s, err := supervisor.ReadSeed(supervisor.SeedPath(stateDir))
	if err != nil {
		die(err)
	}
	if s.StateDir != stateDir || s.RuntimeDir != runtimeDir {
		die(fmt.Errorf("supervisor seed directory mismatch"))
	}
	// The seed token goes to whatever listens there.
	if err := fsutil.CheckPrivateRuntime(runtimeDir); err != nil {
		die(err)
	}
	c := supervisor.NewClient(filepath.Join(runtimeDir, "lifecycle.sock"))
	c.Token = s.Token
	return c
}

// readSecretFiles reads Secret values given as name=path; "-" is stdin,
// for at most one value.
func readSecretFiles(specs []string) (map[string][]byte, error) {
	out := map[string][]byte{}
	stdin := false
	for _, s := range specs {
		name, path, ok := strings.Cut(s, "=")
		if !ok || name == "" || path == "" {
			return nil, fmt.Errorf("--from-file %q is not name=path", s)
		}
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("value %q given twice", name)
		}
		var b []byte
		var err error
		if path == "-" {
			if stdin {
				return nil, fmt.Errorf("only one value can come from stdin")
			}
			stdin = true
			b, err = io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
		} else {
			b, err = os.ReadFile(path)
		}
		if err != nil {
			return nil, err
		}
		out[name] = b
	}
	return out, nil
}
