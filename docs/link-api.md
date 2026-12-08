# Link API

The API as OpenAPI: [link.yaml](openapi/link.yaml) and [dial.yaml](openapi/dial.yaml). A body with a field this API does not list is ignored (plugins are deployed at different versions); the fields it does list are still validated.

A **link** is a plugin that moves bytes between machines. It never says who is
on the other end: Warren proves that itself with node keys inside every pipe
(TLS 1.3, see [architecture.md](architecture.md#the-channel)).

Implemented by `internal/linkapi` (Warren's side) and the SDK package
[sdk/go/link](../sdk/go/link) (a plugin's side: `Client`, `Route`, `Self`,
`Network`, `ReadConfig`, `ReadSections`, `ReadConfigIfServed`,
`ReadSectionsIfServed`, `ListenRetry`). [sdk/go/link/bootstrap](../sdk/go/link/bootstrap)
is the optional bootstrap protocol and [sdk/go/link/tcplink](../sdk/go/link/tcplink) a
plain TCP link built on `sdk/go/link`. `warren-tailscale`, `warren-link-tcp`,
`warren-link-ssh` and `warren-link-wireguard-netstack` all use `sdk/go/link`.

Each operation uses a new HTTP/1.1 connection.

## Sockets

The plugin finds its program directory in `WARREN_PROGRAM_DIR`
(`$XDG_RUNTIME_DIR/warren/<mesh>/programs/<program>/`) and there:

- Warren makes and listens on `link.sock`: the plugin connects to it.
- The plugin makes and listens on `dial.sock`: Warren connects to it.

The plugin listens on `dial.sock` before it reports routes. `sdk/go/link`
makes `dial.sock` beside the `link.sock` it is given.

## Handshake configuration and capabilities

Before reporting routes a plugin can read `GET /v1/link/config` on
`link.sock`. Warren returns `{"config": {...}, "shared": {...}}` with the
Link's `spec.config` and `spec.shared`; both are always present, `{}` when
empty. Each section is a JSON object of at most 64 KiB. `config` holds this
node's own values; `shared` holds the values every node of the mesh must carry
identically (a joined node is warned when its `shared` differs from its
sponsor's, and burrow copies the sponsor's). A plugin reads each key from one
section only. A client that decodes only `config` keeps working
(`ReadConfig` in `sdk/go/link`; `ReadSections` reads both). Changes to either
section restart a managed link. An external plugin reads them when it starts.

`ReadConfigIfServed` and `ReadSectionsIfServed` read the sections only when
`link.sock` exists, retrying for about five seconds while Warren starts, and
report false when it does not, so a plugin run by hand falls back to its flags.

Every `PUT /v1/link/routes` can include `capabilities` alongside `self` and
`routes` (at most 32 names of 1 to 64 bytes). The current capability list
comes from the newest held request. The name `bootstrap` advertises the two
optional HTTP endpoints on `dial.sock`.

## Routes and self: `PUT /v1/link/routes`

The plugin connects to `link.sock` and sends:

```
PUT /v1/link/routes HTTP/1.1
Host: warren
Content-Type: application/json
Content-Length: 142

{"self": {"name": "laptop", "address": "100.64.0.10:7778"},
 "routes": [{"name": "server", "address": "100.64.0.11:7778"}]}
```

Warren reads the body and answers at once with the headers only, and keeps the
response open:

```
HTTP/1.1 200 OK
Transfer-Encoding: chunked
```

The request is **held**. The link is **up** while at least one routes request
is held open, and **down** when none is. The plugin keeps the connection open
and does not send anything more on it.

- `self` is this machine on the network. Warren uses `self.name` as the
  default node name for `warren mesh init` and `warren mesh join`, and `self.address` as
  the route address that goes into an invite code. A plugin that cannot tell
  its own routable address should not be used to make invites.
- `routes` is the whole list. `name` is a hint (the machine's name on this
  network); `address` is opaque to Warren and only ever handed back to the
  plugin.
- Whenever self or the routes change, the plugin sends a new `PUT` with the
  whole list on a **new connection**. When Warren has answered it, the plugin
  closes the older held connection. Warren uses the list of the newest request,
  so the link stays up through the change.
- When the last held connection closes (the plugin ended, crashed or closed
  them all), Warren treats the link as down: it clears the routes and self and
  closes every channel the link handed over or carried. A plugin that is
  started again, or that lost its connection, sends a new `PUT`.
- `routes` is required (it may be empty), at most 1024 entries, each with an
  `address` of 1 to 512 bytes and a `name` of at most 253 bytes; `self` may be
  left out and has the same limits (its address may be empty). The body is at
  most 1 MiB. Errors before the `200` (JSON body
  `{"error": "<code>", "detail": "..."}`, code also in `X-Warren-Error`):
  `400 bad-request`, `413 too-large`.

## Channels Warren wants: `CONNECT` on `dial.sock`

For each channel Warren wants, it connects to the plugin's `dial.sock` and
sends:

```
CONNECT 100.64.0.11:7778 HTTP/1.1
Host: 100.64.0.11:7778

```

The plugin tries to reach the address and answers:

```
HTTP/1.1 200 OK

```

after which the connection is raw bytes to the remote end, in both directions.
Or it answers an error status with the usual JSON body and `X-Warren-Error`:

```
HTTP/1.1 502 Bad Gateway
X-Warren-Error: not-sent
Content-Type: application/json

{"error": "not-sent", "detail": "connection refused"}
```

`502 not-sent` means nothing reached the other end. `504 not-sent` is the same
after a timeout. A request that is not a `CONNECT` (and not a bootstrap
request, when the plugin serves bootstrap) gets `400 bad-request`. Warren
bounds the whole exchange with a 30 s deadline and gives up (and closes the
connection) if the plugin has not answered by then. Warren refuses on its own,
without connecting, an address that is empty, over 512 bytes, or holds a
space or a control character. The plugin should give up on its own dial
sooner: `sdk/go/link` uses 10 s by default (`Client.DialTimeout`), as do the
plugins that ship.

The plugin accepts any address Warren gives it, also one it did not list (an
invite names a route the plugin may not have seen yet, and a sponsor dials
back the address a joined node gave for itself).

## Bootstrap on dial.sock

A plugin that advertises the `bootstrap` capability also answers these on
`dial.sock` (`sdk/go/link/bootstrap`: `Handler` on the plugin's side,
`NewClient`, `ProbeTarget` and `Send` on the caller's side, which is
`warren node burrow`). The plugin tells them from a `CONNECT` by the request line.

- `POST /v1/bootstrap/probe` accepts `{"target":"user@somewhere"}` (a body of
  at most 4096 bytes; `target` is 1 to 512 bytes without NUL, CR or LF) and
  returns `{"platform":"linux/amd64"}` (`os/arch`, lowercase letters, digits
  and `_`). The link assigns meaning to the target. Errors: `400 bad-request`,
  `400 bad-target` (the link will not reach a target in this form; the
  detail says why and is shown to the user, so it names no local paths),
  `413 too-large`, `502 probe-failed` (the platform could not be determined,
  also after 30 s; the link logs the cause and does not answer it, since it
  can carry local paths or the remote's output).
- `POST /v1/bootstrap/run` accepts a `multipart/form-data` body of exactly two
  parts in this order. The `request` part (`application/json`, at most
  128 KiB) holds `target`, `files` (1 to 256), `command`, and optional
  `stdinFile`. Each file has a `path`, a lowercase hex `sha256`, and a `mode`
  (384 for 0600 or 448 for 0700). A `path` is a flat name of 1 to 100 bytes:
  lowercase letters, digits, `.`, `_` and `-`, starting with a letter or
  digit, not ending in a dot, and not a Windows device name (`con`, `prn`,
  `aux`, `nul`, `com0` to `com9`, `lpt0` to `lpt9`, also with an extension),
  and listed once. The `archive` part (`application/x-tar`) is an
  uncompressed tar containing exactly those regular files, at most 1 GiB of
  file data in all, with nothing but zero padding after it. The link bounds
  the upload and verifies the hashes, modes and names before sending
  anything. Errors: `400 bad-request`, `413 too-large`.
- `command` is an argv array (1 to 128 elements, each at most 4096 bytes of
  printable ASCII) whose first element names an uploaded file of mode 0700.
  The link runs it in the target staging directory. With `stdinFile`, that
  uploaded file (at most 64 KiB, not the command itself) becomes the
  command's input. Secret contents belong in files in the archive and must
  stay out of argv.
- A successful upload gets an HTTP 200 response (`application/octet-stream`)
  that streams output with the `X-Warren-Bootstrap-Exit` trailer (`ok` or
  `failed`). The command gets at most 10 minutes. The caller treats a missing
  trailer as an interrupted reply. Output and trailers do not prove mesh
  membership.

## Incoming channels: `POST /v1/link/channels`

A pipe someone else opened to this machine is handed to Warren on a new
connection to `link.sock`:

```
POST /v1/link/channels HTTP/1.1
Host: warren
X-Warren-Link-Address: 100.64.0.11:51234
Connection: Upgrade
Upgrade: warren-channel

HTTP/1.1 101 Switching Protocols
Connection: Upgrade
Upgrade: warren-channel
```

No body. After `101` the connection carries raw bytes in both directions; the
plugin copies them to and from the network unchanged.

Errors before `101`: `400 bad-request` (no `Upgrade: warren-channel`),
`404 no-target` (the link is not up: no routes request is held), `429 busy`
(64 incoming channels on this link are already in Warren's handshake, or 8
from the same address and 32 more waiting for one of those, or the channel
waited 3 s for one). Addresses are grouped by IP without the port, IPv6 by
/64 (`link.AddressGroup`). A /64 is usually a whole LAN, and a host may use
any address in it, so the nodes of one IPv6 LAN share one address's slots,
as machines behind one IPv4 NAT address do; honest handshakes take
milliseconds, so this only matters with a hostile host on the same segment.
A loopback address, or none, counts only against
the link's 64, so a plugin that forwards connections (ssh -W) is not held
to one address's 8. Give the remote address in `X-Warren-Link-Address` so
one address cannot take all of the link's handshake slots. `sdk/go/link`
(`Client.Incoming`) leaves the up check to Warren: it sends every
connection and closes the ones Warren refuses.

## Handing over the connection

Copying every byte between the network and Warren costs the plugin CPU for
as long as a channel lasts. When the plugin's connection is a socket of its
own (a TCP connection, as with the tcp link), it can give Warren that socket
instead, attached (`SCM_RIGHTS`) to one byte on the unix connection it
already holds, and leave the channel. Warren then reads and writes the
network itself. Both sides offer or ask with `X-Warren-Hand-Over: fd` and go
on copying unless the other confirms, so a plugin and a Warren of different
versions, a connection that is not a socket of the plugin's own, or a
platform without unix sockets work as before. Of the links that ship, tcp
and tailscale hand over both ways. The ssh link hands over its incoming
channels (loopback TCP connections from sshd) and copies its dialed ones,
which run through an ssh process.

The HTTP exchange only negotiates:

- On `dial.sock`, Warren adds `X-Warren-Hand-Over: fd` to its `CONNECT`. A
  plugin that can hand the dialed connection over answers
  `HTTP/1.1 200 OK` with `X-Warren-Hand-Over: fd`. Any other plugin answers
  a plain `200` and copies.
- On `POST /v1/link/channels`, the plugin may add `X-Warren-Hand-Over: fd`
  to the request. When Warren will take the socket it answers `101` with
  `X-Warren-Hand-Over: fd`. A `101` without it means Warren did not (an
  older Warren, a request with bytes after it, or no unix connection): the
  plugin copies as before.

Once the HTTP message that confirms is written, the unix connection carries
exactly this, and nothing else:

1. Warren writes one byte, the ask (`A`). It does so only once it has
   parsed the answer or the request and holds nothing buffered past it.
   For a dial, bytes buffered after the plugin's answer make Warren refuse
   the channel (`not-sent`). For an incoming channel, bytes buffered after
   the request make Warren not confirm: it answers `101` without
   `X-Warren-Hand-Over` and the plugin copies. The plugin writes nothing
   after its HTTP message until it has read the ask.
2. The plugin answers with exactly one byte (`S`) that carries exactly one
   descriptor, its connected TCP socket to the remote end.
3. Warren makes one `recvmsg` for that byte, with a one byte buffer and a
   control buffer large enough for any number of descriptors a sender can
   deliver, within a deadline (10 seconds). It refuses the socket, closing
   every descriptor it received (macOS installs all of them even when the
   buffer is too small), if the message was
   truncated, did not carry exactly one descriptor, or the socket is not a
   connected TCP socket (a unix socket is refused too, because one end of
   a socketpair lets its owner send descriptors to Warren). Otherwise it writes one byte, the
   acknowledgement (`K`).
4. The plugin keeps its own copy of the socket until it reads the
   acknowledgement or the connection ends, under a timeout. It then closes
   the unix connection to Warren first, and its copy of the socket after it.
   (On macOS a socket in flight whose only reference is the sender's can be
   dropped with its pending data, so the sender's copy must outlive the
   transfer. Closing the unix connection first means that once the copy is
   gone, an acknowledgement can no longer arrive for it.)

Every other read on these connections is a plain read, and a plain read
keeps no descriptor: a plugin that attaches a descriptor to its HTTP
message, or to anything but the one byte of step 2, gains nothing and leaks
nothing into Warren. The socket can arrive at one point only. Linux's
kernel does this itself, closing a descriptor attached to bytes a plain
read consumes. macOS and the BSDs do not: they install it in the reader's
table, without close-on-exec, and drop the message that named it. There
Warren reads every unix connection it accepts (`link.sock` and its other
sockets) or dials (`dial.sock`, supervisor and program sockets) through a
reader that closes every descriptor that arrives with the bytes, so the
guarantee is the same; the handover's own receive is the one read that does
not go through it.

Once the ask has been written the stream is no longer plain HTTP, so there
is no falling back to copying: a refusal, a missing answer, or a failed
exchange ends that channel with an error (a dial fails with `not-sent`; an
incoming channel is closed and its handshake slot freed), and the plugin
closes its connection to the network. Before the ask, a plugin that did not
offer or confirm simply copies.

A handed over socket shares its open file description with the plugin's
copy, so a plugin that kept a copy could still disturb the channel: shut it
down, or make it blocking. Warren does not depend on the socket's flags. Each
read and write it makes on a handed over socket is a single non-blocking
system call (`MSG_DONTWAIT`, whatever the description's flags are), and when
the call would wait, Go's runtime poller waits for the socket instead, with
the connection's deadlines and `Close` acting on that wait. No call of
Warren's can block in the kernel, so no number of clearings and restorings of
the flag holds a thread or a slot beyond the deadline. A plugin runs as the
same user as Warren, so it could do worse anyway; it is trusted with the
liveness of the channels it hands over, as it is with those it copies. Warren
shuts each handed-over socket down before closing it, because the plugin's
copy would otherwise keep the connection open after Warren's close, and
closes the channels of a link that goes down each on its own, so one such
socket cannot keep the link from coming back. `sdk/go/link`
does all of this for a `Network` whose connections are `*net.TCPConn`; any
other connection is copied.

## Half close

A half close (`CloseWrite`) in either direction, on a `CONNECT` connection or
on an incoming channel, must be passed on as a half close on the other side;
the plugin closes both when both directions have ended.

## What a plugin promises

- It never reads or changes the bytes of a channel, and hands over only the
  socket of the channel it was asked for. Once it has confirmed or been
  confirmed a hand over, it writes nothing on the unix connection until it
  reads the ask, answers it with one byte and one descriptor, keeps its own
  copy of the socket until it reads the acknowledgement, then closes the unix
  connection and after it its copy, and
  never changes it, or Warren's timeouts on that channel stop applying.
- It only lists routes it can actually try to reach.
- It accepts a `CONNECT` for any address, also one it did not list.
- It keeps one routes request held for as long as it can serve Warren, and
  stops holding it when it cannot.

## Plugins that ship

`warren node add <binary>` applies the plugin's template of objects, the same
objects the regular presets install. A template sets no `shared` or `config`
section, so the plugin's defaults below apply. What add does with objects that
already exist is described under
[Supervision](architecture.md#supervision). Every
program takes `--dir` (default `$WARREN_PROGRAM_DIR`).

- `warren-tailscale` (Link `ts` and Admission `ts`, program `tailscale`):
  routes are the online tailnet peers that carry the tag (the Link's shared
  `tag`, else `--tag`, default `tag:warren`), at port 7778 (the Link's shared
  `port`, else `--port`), at most 1024, refreshed every 10 s from tailscaled.
  It listens on the machine's tailnet IPv4 address and dials from it.
  Connections from machines without the tag are dropped before Warren sees
  them. It also has the admission role ([admission-api.md](admission-api.md)).
  Flags: `--tag`, `--port`, `--socket` (tailscaled, default
  `/var/run/tailscale/tailscaled.sock`), `--dir` (required).
- `warren-link-tcp` (Link and program `tcp`): plain TCP. The Link's shared
  `port`, when set, replaces the port of `--listen`. Flags:
  `--listen` (default `:7779`), `--name` (default the host name up to its
  first dot), repeated `--peer name=host:port` (the fixed route list),
  `--dir`. `--advertise` sets the address put into invites: a host alone
  takes the listener's port, a `host:port` must agree with it (the plugin
  refuses to start otherwise). With a wildcard listener the default is the
  host name and the actual listener port. A port in use is retried for 10 s
  (`ListenRetry`). It drops connections beyond 256 not yet handed to
  Warren, or beyond 40 from one address (as Warren groups them). Anyone who
  can reach the port can open channels and hold handshake slots until
  Warren's deadline, which the limits only spread out, so keep the port on
  networks you trust (the default listens on every interface).
- `warren-link-wireguard-netstack` (Link, StoreAccess and program
  `wireguard-netstack`): WireGuard over UDP, in userspace with no tunnel
  device, so it needs no privileges and no kernel support. It is a plain
  Link: no `bootstrap` capability and no admission role, so a node joins over
  another link (tcp or ssh) first. Each node publishes one Status,
  `x.wireguard-netstack.endpoint`, with its WireGuard public key, name and
  UDP candidates (the Link's `endpoints`, then its interface addresses), and
  reads the same Status of every other member. Its routes are the members
  whose advert it holds and that have completed a WireGuard handshake; an
  address is `wireguard-netstack-<64 hex of the WireGuard public key>`. A
  member that is removed stays a WireGuard peer for 10 minutes so its leave
  gets acknowledged. The WireGuard key is the one Warren derives for the
  Program ([store-api.md](store-api.md#derived-keys)), so a node has no key
  file and re-adding the Program keeps its key (a full reinstall of Warren
  makes a new node key and so a new WireGuard key). Inside the tunnel a node
  has an IPv6 address derived from the mesh id and its key, nothing else is
  reachable through it, and Warren's own channel runs over it as over any
  link (TLS 1.3 with node keys inside WireGuard). It listens on UDP port
  7782; a second mesh on one host needs its own `listenPort` (see the
  [install guide](install.md#several-meshes-on-one-host)). Its Link
  `config` keys, all optional: `listenPort` (default 7782; 0 takes an
  ephemeral port, and the advert follows it), `endpoints` (a list of
  `host:port`, host may be a DNS name, at most 8, advertised first),
  `autoEndpoints` (default true: advertise this host's interface addresses),
  `keepalive` (seconds, default 25, 0 is off), `mtu` (1280 to 1420, default
  1420), `allowLoopbackEndpoints` (default false, for tests), `mode` (only
  `netstack`) and `key` (only `derived`). It has no `shared` section. An
  unknown key is ignored with a warning in the log; an invalid value exits
  with code 2, naming the key. Flags: `--dir` (default
  `$WARREN_PROGRAM_DIR`) and `--version`. The binary is built on the
  repository's release Go only, because gVisor's network stack reaches into
  the Go runtime. See the
  [install guide](install.md#wireguard-link) for the cutover from tcp.
- `warren-link-ssh` (Link and program `ssh`): routes are `user@host` (IPv6
  hosts use brackets). Warren channels use `ssh -W 127.0.0.1:<warrenPort>`
  and the target plugin can listen on loopback. It advertises `bootstrap`,
  which uses system `ssh` and SFTP-backed `scp`. Host keys must already be in
  `known_hosts`. It has no flags but `--dir` and needs Warren's `link.sock`.
  See the [install guide](install.md#ssh-link-configuration) for its Link
  sections (`warrenPort` is shared, the rest is config).
