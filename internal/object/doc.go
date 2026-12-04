// Package object is Warren's one signed object model: the manifest shape
// (apiVersion, kind, metadata, and spec for wishes or body for facts), the
// signed envelope that carries it, the uid derivation, the total order of
// versions, tombstones, the table of who may write which identity, name
// grammar, and structural validation per kind.
//
// It is pure data and checks: no storage, no networking, no policy
// evaluation. Whether a signer is an active member, whether a NodePolicy
// accepts a request, and whether a request's base matches the target's
// committed version are questions for the layers above, which use the
// classification and shape checks here.
package object
