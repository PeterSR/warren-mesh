# Try it on two machines

The README has the short version. This page walks through the same four
steps and explains what each one did.

This joins a laptop and a server, runs a small service on the laptop and
reaches it from the server. Both machines run Linux with systemd. Both need
`socat`, and the laptop must reach the server over SSH with a key and no
password prompt.

## 1. Install on the laptop

Download Warren on the laptop from the
[latest release](https://github.com/warren-mesh/warren-mesh/releases/latest), and install the
laptop as the first node of a new mesh:

```sh
curl -fsSL https://warren-mesh.github.io/warren-mesh/install.sh | sh -s -- --node laptop
```

The [script](../site/install.sh) puts `warren` in `~/.local/bin`, checks it against the
release's `checksums.txt` (and, when `cosign` is installed, that the checksums were signed by
this repository's release workflow), then runs `warren node install` with the arguments after `--`.
Make sure `~/.local/bin` is on your `PATH`, then:

```sh
warren status
```

```
NODE:        laptop
MESH:        jmvrog2qyvqdjlkr2y2pk2dobzvvxdmf
STATE:       active
MEMBERS:     1
GENERATION:  9
SUPERVISOR:  systemd

LINKS
NAME   PROGRAM           UP    ADDRESS
tcp    warren-link-tcp   yes   192.168.1.20:7779
ssh    warren-link-ssh   yes   <none>

PROGRAMS
NAME     STATE     AGE
update   running   12s
```

To download by hand instead, take `warren-linux-amd64` or `warren-linux-arm64` from the release,
put it on your `PATH` as `warren`, and run `warren node install --node laptop`.

A release of Warren trusts the release keys built into it. `warren node install`
fetches the signed preset for your platform (a signed list of the binaries a
node runs and how to start them) and the programs it names from the same
release, and checks them against those keys. Warren now runs under a systemd
user unit and starts when you log in. It started a TCP link on port 7779, an
SSH link and the update program. `warren status` prints the node, its links,
its peers and its programs as text; `-o wide` adds columns and `-o json` prints
the control API's answer for scripts. Run `warren --help` to list the commands.

## 2. Add the server

Add the server with `warren node burrow`. The new node joins the mesh over the TCP
link:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/burrow-dark.svg">
  <img alt="warren node burrow: laptop asks the server's platform over SSH, uploads the binaries, signed preset and a one-time invite and runs the installer. The server's warren joins with the invite over the TCP link, and laptop checks its key." src="images/burrow-light.svg">
</picture>

```sh
ssh user@server loginctl enable-linger   # accept the host key; keep Warren running after logout
warren node burrow user@server --node server
warren members
```

```
NAME     KEY                                                   ACTIVE   LEFT
laptop   ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM   yes      no
server   ed25519:Qm9iJ1xYtq8cH5oV3k2pEw7nL0aFdRzS4uGyT6bXvMI   yes      no
```

The first SSH line accepts the server's host key and runs
`loginctl enable-linger` there, so that Warren keeps running on the server
after you log out.

Burrow connects over SSH, picks the preset for the server's platform, copies
the binaries and the preset with a one-time invite, and runs the installer
there. The server then dials the address in the invite, which is the laptop's
host name and port 7779, so the server must be able to resolve that name and
reach that port. The laptop reaches the server the same way, by the server's
host name and port 7779.

Burrow prints `burrowed server (ed25519:...)` once the server is a member,
and `warren members` lists both nodes. Burrow also lets the laptop manage the
server: `warren status --node server` and `warren logs --node server -f` work
from the laptop. The server needs no copy of `warren` on its `PATH`, but if
you want the command there, download it the same way.

## 3. Run a service on the laptop

Now run a service on the laptop. This one is `socat`, which sends every byte
back and knows nothing about Warren:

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

`path` and `args` say what to run, and the supervisor starts it. With
`inbound: raw`, Warren connects to the socket the program listens on. `allow`
says who may open streams to the service. Here it is the operator of the
server, who arrives as `warren@server`.

## 4. Reach it from the server

Reach it from the server:

```sh
ssh user@server 'echo hello | socat - UNIX-CONNECT:$XDG_RUNTIME_DIR/warren/default/admin/to/echo@laptop.sock'
```

This prints `hello`, which went through both warrens and a TLS channel. The
operator's `admin/to/` directory has a socket for every service the node can
see, and `default` is the name of the mesh on this machine. Services reach
each other the same way, through their own `to/` sockets or the service API
([service-api.md](service-api.md)).

From Warren 0.1.5 on, `warren dial` does the same without `socat` or the path.
On the server, with `warren` on its `PATH`:

```sh
echo hello | warren dial echo@laptop
```

## Joining without SSH

To join a machine without SSH, run `warren mesh invite --node pi --out pi.invite`
on a member, download `warren` on the new machine as above, copy the file
over and run `warren node install --join-file pi.invite` there. The
[install guide](install.md) covers both ways, presets, trust and several
meshes on one machine.
