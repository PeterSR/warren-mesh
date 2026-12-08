# OpenAPI documents

Every API in Warren has an [OpenAPI 3.1](https://spec.openapis.org/oas/v3.1.0)
document here. They define each API; the prose in [docs](..) explains it. The
handlers check what they receive against the same rules, and tests hold each
handler against its document (see "How it is kept true").

| Document | API | Served by | Who calls it |
|---|---|---|---|
| [control.yaml](control.yaml) | Control API, `control.sock` | Warren | operators, the `warren` command |
| [service.yaml](service.yaml) | Service API, `service.sock` | Warren | a Program with a Service |
| [store.yaml](store.yaml) | Store API, `store.sock` | Warren | programs with a StoreAccess role |
| [instream.yaml](instream.yaml) | The inbound stream request on `in.sock` | the service | Warren |
| [link.yaml](link.yaml) | Link API, `link.sock` | Warren | a link plugin |
| [dial.yaml](dial.yaml) | `dial.sock` (`CONNECT` and optional bootstrap) | the link plugin | Warren |
| [admission.yaml](admission.yaml) | Admission API, `admission.sock` | Warren | an admission plugin |
| [supervisor.yaml](supervisor.yaml) | Supervisor API: `supervisor.sock`, and `lifecycle.sock` (each operation names its socket in `x-warren-socket`) | Warren; the supervisor | a supervisor; Warren and the `warren` command |
| [peer-objects.yaml](peer-objects.yaml) | The signed-object peer protocol: channels, sync, requests, stream opens | every node | other nodes |
| [peer.yaml](peer.yaml) | The service directory, on a peer session | every node | other nodes |
| [update.yaml](update.yaml) | `warren-update/2`, the update plugin's stream protocol | the update plugin | other members' update plugins |

All of them are HTTP/1.1 on unix sockets (or inside a channel), with JSON
bodies, apart from the multipart bootstrap upload. A few things are not plain request and response, and the documents
say how they are written:

- **Upgrade endpoints** answer `101 Switching Protocols` and the connection
  becomes something else. The 101 response lists the `Upgrade` value and the
  headers that come with it, and the request lists the headers it must carry.
  The upgrade values are `warren-stream` (a raw byte pipe), `warren-channel`
  (a raw channel from a link), `warren-peer` (HTTP/2 between nodes) and
  `h2c-warren` (HTTP/2 for an admission plugin's session).
- **Held requests** (`PUT /v1/service/presence`, `PUT /v1/link/routes`) answer
  `200` at once and keep the response open; the request staying open means
  something (the service or the link is up).
- **Long polls** take a cursor `since` and either `watch` (the service query
  and secrets) or `wait` in seconds (at most 25 for the peer objects, 60 for
  the peer services).
- **Operations on an upgraded connection** (the admission checks and
  verdicts, the peer objects and services) are served on the HTTP/2
  connection that the handshake or open request switched to. The supervisor
  API stays HTTP/1.1: its handshake returns a session id that later
  requests on the same connection carry. They are in the same document as the request that
  starts the session, and the description says so.
- **`CONNECT`** has no operation in OpenAPI 3.1, so [dial.yaml](dial.yaml)
  writes it as an `x-connect` entry under the path item. The path is the
  address.

## Errors

Every refusal is a non-2xx status, the code in `X-Warren-Error`, and a JSON
body `{"error": "<code>", "detail": "<what is wrong>"}`. Each document has the
`Error` schema and the `X-Warren-Error` header in its components. A body that
is not valid is `400 bad-request`, and one over the limit of its endpoint is
`413 too-large`. The supervisor API names its codes after the
operation (`handshake`, `status`, `instance`, `logs`, `attempt`) and answers
`426 unsupported` to a contract version it does not speak.

## Unknown fields

This is the rule for what a reader does with a field it does not know. It is
decided by who is on the other end.

**Operator APIs refuse unknown fields.** The control API is typed by a
person or a script that should learn about a typo. A field the handler does not know is a
mistake, and silently dropping it hides it. The handler answers `400
bad-request` and `detail` names the field. Their request schemas say
`additionalProperties: false`. The handlers also check what the schema says:
required fields, enums, lengths, counts.

**Plugin-facing APIs ignore unknown fields.** Every part of Warren is
pluggable, and plugins are deployed over the mesh at different versions, so a
plugin may send a field this Warren does not know yet (and the other way
round). The link API (`PUT /v1/link/routes`, `dial.sock`), the admission API,
the supervisor API (except the operator's rollback on
`lifecycle.sock`, which is strict), the store API and the service API
therefore ignore fields they do not list; their request schemas leave `additionalProperties`
open (`true`). They still validate the fields they do know: required fields,
enums, lengths, counts.

**Facts and the peer protocol ignore unknown fields too.** Nodes of different
versions share a mesh, and a mesh is upgraded one node at a time, so a node
must accept what a newer node sends and a newer node must accept what an older
one sends. This covers:

- the open request on a channel and the answers of the peer endpoints
  ([peer.yaml](peer.yaml));
- the bodies of facts (Status, Endorsement, Leave) and the envelope around
  every signed object ([peer-objects.yaml](peer-objects.yaml)); a wish's spec
  is different: a target refuses to commit one with a field it does not know.

Lenient does not mean unchecked: a field the reader knows is still validated
(required, enums, sizes), and a value outside its enum is refused. What is
ignored is only the extra fields. These schemas leave `additionalProperties`
open on purpose.

An answer from Warren is always read leniently by its client, in every API:
Warren may add fields to an answer, and a client has to ignore the ones it does
not know.

## How it is kept true

The code does the checking, and the tests check the code against the documents
(`sdk/go/testkit/openapitest` is the helper; outside Warren's own packages it uses
only the standard library and the YAML module that Warren already depends
on). `TestEveryDocumentIsChecked` fails when a document here has no route
test. For each document:

- the set of paths and methods in the document is exactly the set the handler
  serves (every route is in the document, and every documented route reaches a
  handler: no 404, no 405);
- every example in the document is valid against its own schema;
- every request body in the document is sent to the handler with one rule
  broken at a time (an unknown field, each required field left out, a value
  outside an enum, a string over `maxLength`, a list over `maxItems`) and
  must get `400` or `413`, except the unknown field, which is refused only
  where the API declares itself strict (`additionalProperties: false`) and must
  be accepted where it is lenient. Each test declares the policy of every
  operation (`Lenient`), and fails if it disagrees with the schema;
- the documented limits (`maxItems`, `maxLength`) are the constants in the code.

A new endpoint without a body check fails the test, so a new request cannot go
in without a schema. The supervisor API is the exception: its routes,
sockets and examples are checked, its bodies only by the supervisor tests.
