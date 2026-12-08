<p align="center"><img src="docs/images/logo.svg" alt="Warren" width="96"></p>

# Warren

Warren joins your own machines into a small mesh with no server in the
middle. A program on one machine reaches a program on another by a name such
as `echo@laptop`, through a unix socket, and Warren checks the other machine's
key and carries the bytes. It is for a person or a small group with a few
machines of their own, such as a laptop, a home server and a Raspberry Pi.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mesh-dark.svg">
  <img alt="Three machines, laptop, server and pi, each running warren, joined by TCP, Tailscale and SSH links. Services are named service@node." src="docs/images/mesh-light.svg">
</picture>

Each machine runs one `warren` process, which holds the machine's ed25519 key
and the mesh's signed objects. Links are separate programs that move bytes
over TCP, a tailnet or SSH. Inside every link the two warrens run TLS 1.3 and
check each other's key, so a link, a relay or the network cannot pretend to be
a member. Everything runs as your own user, without root.

Warren is at version 0.1.1. It is tested on Linux. It builds for macOS and
Windows, but those are less tested, and some protections that need Linux
features are weaker there. An operator identity separate from machine keys,
removing a lost machine from the mesh, and forwarding streams between
machines that have no direct route are not done yet ([architecture.md](docs/architecture.md#not-done-yet)).

## Try it on two machines

You need two Linux machines with systemd and `socat`, SSH from the laptop to
the server with a key, and port 7779 open between them by host name.
[docs/try-it.md](docs/try-it.md) has the same steps with what each one does.

**1. Install on the laptop**, from the
[latest release](https://github.com/warren-mesh/warren-mesh/releases/latest):

```sh
curl -fsSL https://warren-mesh.github.io/warren-mesh/install.sh | sh -s -- --node laptop
export PATH=~/.local/bin:$PATH   # if it is not there already
```

The [script](site/install.sh) puts `warren` in `~/.local/bin`, checks it against the release
checksums (and its signature when `cosign` is installed), then runs `warren node install --node laptop`.

**2. Add the server** over SSH:

```sh
ssh user@server loginctl enable-linger   # accept the host key; keep Warren running after logout
warren node burrow user@server --node server
warren members
```

**3. Run a service** on the laptop, here `socat` echoing bytes back:

```sh
cat > echo.yaml <<EOF
kind: Service
metadata: {name: echo}
spec:
  path: /usr/bin/socat
  args: ["UNIX-LISTEN:$XDG_RUNTIME_DIR/echo.sock,fork", "EXEC:cat"]
  inbound: raw
  listen: $XDG_RUNTIME_DIR/echo.sock
  allow: ["warren@server"]
EOF
warren apply -f echo.yaml
```

**4. Reach it** from the server. This prints `hello`:

```sh
ssh user@server 'echo hello | socat - UNIX-CONNECT:$XDG_RUNTIME_DIR/warren/default/admin/to/echo@laptop.sock'
```

## How a node works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/node-dark.svg">
  <img alt="Inside one node: a supervisor runs warren and the programs. warren holds the node key, the signed objects and the channels, and talks to each program over a unix socket. You talk to warren over control.sock." src="docs/images/node-light.svg">
</picture>

Warren starts nothing itself. A supervisor, `warren-systemd` or `warren-exec`,
starts Warren at login and runs the programs Warren lists. What should run is
a set of signed objects such as `Program`, `Service` and `Link`, which you
change with `warren apply`. Each program gets a directory of unix sockets for
its role. A change to another node is a signed request, which that node
accepts or refuses by its own policy. Upgrades reach the nodes as signed
Distributions, rolled out a few nodes at a time, and a Warren upgrade that
does not come up is rolled back ([updates.md](docs/updates.md)).

Almost nothing is built into Warren. Links, supervisors, admission, updates
and your own services are separate programs, and you can swap any of them for
one you write, in any language. A program only has to speak the API for its
role, over the unix sockets Warren gives it. Each API has an OpenAPI document
in [docs/openapi](docs/openapi):

| API | Used by | Sockets | What crosses it |
|---|---|---|---|
| [Link API](docs/link-api.md) | <a href="docs/link-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/link-dark.svg"><img alt="link" src="docs/images/roles/link-light.svg"></picture></a> | `link.sock`, `dial.sock` | Routes and channels: Warren asks the link for a pipe to a node, or the link hands Warren an incoming one. |
| [Service API](docs/service-api.md) | <a href="docs/service-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/service-dark.svg"><img alt="service" src="docs/images/roles/service-light.svg"></picture></a> | `service.sock`, `in.sock`, `to/` | A service announces itself, looks up other services and opens or accepts streams. |
| [Admission API](docs/admission-api.md) | <a href="docs/admission-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/admission-dark.svg"><img alt="admission" src="docs/images/roles/admission-light.svg"></picture></a> | `admission.sock` | Should this new key become a member with this name? |
| [Store API](docs/store-api.md) | <a href="docs/store-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/store-access-dark.svg"><img alt="store access" src="docs/images/roles/store-access-light.svg"></picture></a> | `store.sock` | Reading and watching signed objects, publishing status, applying Distributions. |
| [Supervisor API](docs/supervisor-api.md) | <a href="docs/supervisor-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/supervisor-dark.svg"><img alt="supervisor" src="docs/images/roles/supervisor-light.svg"></picture></a> | `supervisor.sock`, `lifecycle.sock` | Which programs should run; the supervisor reports instances, logs and update deadlines. |
| [Control API](docs/control-api.md) | <a href="docs/control-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/operator-dark.svg"><img alt="operator" src="docs/images/roles/operator-light.svg"></picture></a> | `control.sock` | You and the `warren` command: apply, status, logs, leave. |

Run `warren --help` to list its commands.

## Programs

These are the programs in this repository today, and the role each one
plays. They are not part of Warren itself: the release presets bundle them
as a starting set. A preset runs `warren` with one supervisor
(`warren-systemd` on Linux with systemd, `warren-exec` elsewhere), the TCP,
SSH and WireGuard links and `warren-update`. `warren-tailscale` is in the presets but
off until you turn it on, and the `minimal` preset has only `warren` and
`warren-exec`.

| Program | Role | What it does |
|---|---|---|
| `warren` | <a href="docs/architecture.md#on-one-machine"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/node-dark.svg"><img alt="node" src="docs/images/roles/node-light.svg"></picture></a> | The node: key, objects, channels, sockets. |
| `warren-link-tcp` | <a href="docs/link-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/link-dark.svg"><img alt="link" src="docs/images/roles/link-light.svg"></picture></a> | Moves bytes over plain TCP to fixed peers. |
| `warren-link-ssh` | <a href="docs/link-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/link-dark.svg"><img alt="link" src="docs/images/roles/link-light.svg"></picture></a> | Moves bytes over OpenSSH, and runs the installer on another machine for `burrow`. |
| `warren-link-wireguard-netstack` | <a href="docs/link-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/link-dark.svg"><img alt="link" src="docs/images/roles/link-light.svg"></picture></a> | Moves bytes over WireGuard in userspace, with keys derived from the node key. |
| `warren-tailscale` | <a href="docs/link-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/link-dark.svg"><img alt="link" src="docs/images/roles/link-light.svg"></picture></a> <a href="docs/admission-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/admission-dark.svg"><img alt="admission" src="docs/images/roles/admission-light.svg"></picture></a> | Moves bytes over a tailnet, and vouches for tagged tailnet machines that want to join. |
| `warren-update` | <a href="docs/service-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/service-dark.svg"><img alt="service" src="docs/images/roles/service-light.svg"></picture></a> <a href="docs/store-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/store-access-dark.svg"><img alt="store access" src="docs/images/roles/store-access-light.svg"></picture></a> | Fetches the artifacts for upgrades from other members and URLs. |
| `warren-systemd` | <a href="docs/supervisor-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/supervisor-dark.svg"><img alt="supervisor" src="docs/images/roles/supervisor-light.svg"></picture></a> | Runs Warren and the programs as systemd user units. |
| `warren-exec` | <a href="docs/supervisor-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/supervisor-dark.svg"><img alt="supervisor" src="docs/images/roles/supervisor-light.svg"></picture></a> | Runs them as plain processes, on Linux, macOS and Windows. |
| `warren-bench` | <a href="docs/service-api.md"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/roles/service-dark.svg"><img alt="service" src="docs/images/roles/service-light.svg"></picture></a> | Measures stream speed. Built from source only, in no preset. |

You can replace any of them with your own program that speaks the same API.
The Go SDK in [sdk/go](sdk/go) is what the programs above are built on.

## Is this just like Kubernetes?

It borrows the shape: you describe what should run as YAML objects with
`kind`, `metadata` and `spec`, apply them with `warren apply`, and a
supervisor on each machine makes them true. Below that it is a different
thing, built for a few machines of your own rather than a cluster:

- **No control plane.** There is no API server, etcd or quorum to host. Every
  machine holds the signed objects itself, and losing a machine loses only
  that machine.
- **Each machine has the last word.** A change another member asks for is a
  signed request, which the machine accepts or refuses by its own policy.
- **No scheduler.** You say which machine runs what. Warren does not move
  work between machines.
- **Plain processes, no root.** Services are ordinary programs running as
  your user. A container runtime is optional, not the base.
- **Names, not a network.** There is no overlay network and no address per
  service. A program reaches `echo@laptop` through a unix socket, and Warren
  carries the bytes inside TLS between the two machines' keys.
- **Any path between machines.** Links are plugins, so machines can meet over
  plain TCP, a tailnet or SSH, and a laptop that sleeps or moves is normal.

## Documentation

- [docs/try-it.md](docs/try-it.md): the two-machine walkthrough, step by step.
- [docs/architecture.md](docs/architecture.md): processes, sockets, identity,
  objects, streams, limits and the threat model.
- [docs/design.md](docs/design.md): the main design decisions and why.
- [docs/testing-with-warren.md](docs/testing-with-warren.md): testing a program
  against real Warren nodes, from a Go test (`sdk/go/meshtest`).
- [docs/install.md](docs/install.md): presets, trust, install, burrow and
  several meshes on one machine.
- [docs/updates.md](docs/updates.md): Distributions, Rollouts and upgrades.
- [docs/secrets.md](docs/secrets.md): secrets for programs.
- The APIs: [service](docs/service-api.md), [link](docs/link-api.md),
  [admission](docs/admission-api.md), [supervisor](docs/supervisor-api.md),
  [store](docs/store-api.md), [control](docs/control-api.md), and their
  OpenAPI documents in [docs/openapi](docs/openapi).
- [RELEASING.md](RELEASING.md), [CONTRIBUTING.md](CONTRIBUTING.md),
  [CHANGELOG.md](CHANGELOG.md) and [SECURITY.md](SECURITY.md).

## Build from source

To run a build of your own, see [docs/install.md](docs/install.md). A build
from source trusts no release key, so it installs from a preset you sign
yourself:

```sh
git clone https://github.com/warren-mesh/warren-mesh
cd warren-mesh
go run ./scripts/modules build -o ~/warren-build/bin/
export PATH=~/warren-build/bin:$PATH
TRUST_KEY=$(warren preset keygen --out ~/warren-build/local.key | awk '/^trust key/ {print $3}')
warren preset build --name linux-systemd --platform "$(go env GOOS)/$(go env GOARCH)" \
  --artifacts ~/warren-build/bin --key ~/warren-build/local.key --out ~/warren-build/preset.yaml
warren node install --node laptop --preset ~/warren-build/preset.yaml \
  --artifacts ~/warren-build/bin --trust-key "$TRUST_KEY"
```

`warren node burrow` takes the same `--preset`, `--artifacts` and `--trust-key`
flags.

## License

MIT, see [LICENSE](LICENSE). Third-party licenses are in
[THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
