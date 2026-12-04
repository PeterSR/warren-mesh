package object

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
)

// Limits.
const (
	MaxPayload = 256 << 10
	MaxSeq     = uint64(1) << 40
	// maxEnvelope bounds the pre-auth parse: base64 of a full payload plus
	// the signature and framing.
	maxEnvelope = MaxPayload/3*4 + 4 + 4096
)

// sigContext prefixes the signed bytes: "warren-object-v1" 0x00 payload.
var sigContext = append([]byte("warren-object-v1"), 0)

// Envelope is the wire and storage form of one signed version. The payload
// and signature are base64url without padding; both are kept and forwarded
// exactly as received.
type Envelope struct {
	Payload string  `json:"payload"`
	Sig     string  `json:"sig"`
	OpSig   *string `json:"opSig"` // reserved: an operator key's signature over the same bytes
}

// Payload is what the signature covers.
type Payload struct {
	Object  Object   `json:"object"`
	Signer  string   `json:"signer"`
	Seq     uint64   `json:"seq"`
	HLC     hlc.Time `json:"hlc"`
	Mesh    string   `json:"mesh"`
	Deleted bool     `json:"deleted"`
}

// Version is a parsed signed version. The raw bytes are authoritative: the
// digest and signature are over PayloadBytes, which are never re-encoded.
type Version struct {
	Envelope     Envelope
	PayloadBytes []byte
	Sig          []byte
	OpSig        []byte
	Digest       Digest
	Payload
}

// Identity returns the identity this version is of.
func (v *Version) Identity() Identity { return v.Object.Identity() }

// Key is Identity().Key().
func (v *Version) Key() string { return v.Identity().Key() }

// Rank is the version's position in the total order.
func (v *Version) Rank() Rank { return Rank{v.Seq, v.HLC, v.Digest} }

// Signer abstracts the signing key; *nodekey.Key satisfies it.
type Signer interface {
	Fingerprint() string
	Sign(b []byte) []byte
}

func signedBytes(payload []byte) []byte {
	out := make([]byte, 0, len(sigContext)+len(payload))
	out = append(out, sigContext...)
	return append(out, payload...)
}

// b64 is strict: no padding, no stray trailing bits (the decoder would
// otherwise accept several encodings of the same bytes), and no CR or LF,
// which encoding/base64 silently skips.
var b64 = base64.RawURLEncoding.Strict()

func decodeB64(s string) ([]byte, error) {
	if strings.ContainsAny(s, "\r\n") {
		return nil, errors.New("line break in base64")
	}
	return b64.DecodeString(s)
}

// Sign validates p, sets its signer to the key's fingerprint, encodes it and
// signs it. The returned Version is already verified.
func Sign(key Signer, p Payload) (*Version, error) {
	p.Signer = key.Fingerprint()
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("object: encode payload: %w", err)
	}
	if len(raw) > MaxPayload {
		return nil, fmt.Errorf("%w: payload of %d bytes", ErrTooLarge, len(raw))
	}
	env := Envelope{
		Payload: b64.EncodeToString(raw),
		Sig:     b64.EncodeToString(key.Sign(signedBytes(raw))),
	}
	v, err := ParseVersion(env)
	if err != nil {
		return nil, err
	}
	if err := v.Verify(); err != nil {
		return nil, err
	}
	return v, nil
}

// ParseEnvelope decodes the JSON envelope with bounded input.
func ParseEnvelope(raw []byte) (Envelope, error) {
	var e Envelope
	if len(raw) > maxEnvelope {
		return e, fmt.Errorf("%w: envelope of %d bytes", ErrTooLarge, len(raw))
	}
	if err := checkJSON(raw); err != nil {
		return e, err
	}
	if f := walkKeys(raw, reflect.TypeOf(e), ""); len(f.alias) > 0 {
		return e, invalidf("envelope key %q differs from a field only by case", f.alias[0])
	}
	if err := decodeLenient(raw, &e); err != nil {
		return e, invalidf("envelope: %v", err)
	}
	return e, nil
}

// MarshalEnvelope is the JSON form of e.
func MarshalEnvelope(e Envelope) ([]byte, error) { return json.Marshal(e) }

// ParseVersion decodes and structurally validates an envelope: sizes,
// base64, duplicate keys, the payload shape, keys, timestamps, seq range,
// names, uid, and the per-kind structure. It does not check the signature;
// call Verify (Decode does both).
func ParseVersion(e Envelope) (*Version, error) {
	if len(e.Payload) > MaxPayload/3*4+4 {
		return nil, fmt.Errorf("%w: payload", ErrTooLarge)
	}
	raw, err := decodeB64(e.Payload)
	if err != nil {
		return nil, invalidf("payload is not base64url: %v", err)
	}
	if len(raw) > MaxPayload {
		return nil, fmt.Errorf("%w: payload of %d bytes", ErrTooLarge, len(raw))
	}
	sig, err := decodeB64(e.Sig)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil, invalidf("bad signature encoding")
	}
	var opSig []byte
	if e.OpSig != nil {
		if opSig, err = decodeB64(*e.OpSig); err != nil || len(opSig) != ed25519.SignatureSize {
			return nil, invalidf("bad opSig encoding")
		}
	}
	if err := checkJSON(raw); err != nil {
		return nil, err
	}
	v := &Version{Envelope: e, PayloadBytes: raw, Sig: sig, OpSig: opSig, Digest: DigestOf(raw)}
	if err := decodePayload(raw, &v.Payload); err != nil {
		return nil, err
	}
	if err := v.Validate(); err != nil {
		return nil, err
	}
	return v, nil
}

// decodePayload reads the payload. Unknown payload fields are ignored (the
// peer protocol ignores unknown fields); the object inside is checked in
// Validate, where the kind decides how unknown object fields are treated.
func decodePayload(raw []byte, p *Payload) error {
	if err := decodeLenient(raw, p); err != nil {
		return invalidf("payload: %v", err)
	}
	f := walkKeys(raw, reflect.TypeOf(*p), "")
	if len(f.alias) > 0 {
		return invalidf("key %q differs from a field only by case", f.alias[0])
	}
	// Unknown top-level or metadata fields make a wish invalid; facts and
	// unknown payload fields are ignored.
	if def, ok := kinds[p.Object.Kind]; ok && !def.fact {
		for _, u := range f.unknown {
			if strings.HasPrefix(u, "object.") {
				return invalidf("unknown field %q in a wish", u)
			}
		}
	}
	return nil
}

// ParseStored decodes an envelope this node already validated and stored or
// journaled, without re-running structural validation: a newer binary with
// stricter rules must still replay and read what an older one accepted. It
// checks only what the bytes themselves decide: encoding, size and JSON
// shape of the payload, and the digest, which it recomputes.
func ParseStored(e Envelope) (*Version, error) {
	raw, err := decodeB64(e.Payload)
	if err != nil {
		return nil, invalidf("payload is not base64url: %v", err)
	}
	if len(raw) > MaxPayload {
		return nil, fmt.Errorf("%w: payload of %d bytes", ErrTooLarge, len(raw))
	}
	sig, err := decodeB64(e.Sig)
	if err != nil {
		return nil, invalidf("bad signature encoding")
	}
	var opSig []byte
	if e.OpSig != nil {
		if opSig, err = decodeB64(*e.OpSig); err != nil {
			return nil, invalidf("bad opSig encoding")
		}
	}
	v := &Version{Envelope: e, PayloadBytes: raw, Sig: sig, OpSig: opSig, Digest: DigestOf(raw)}
	if err := json.Unmarshal(raw, &v.Payload); err != nil {
		return nil, invalidf("payload: %v", err)
	}
	return v, nil
}

// Verify checks the signature (and nothing else) against Payload.Signer.
func (v *Version) Verify() error {
	if !nodekey.Verify(v.Signer, signedBytes(v.PayloadBytes), v.Sig) {
		return ErrBadSignature
	}
	return nil
}

// Decode parses, validates and verifies a JSON envelope in one step.
func Decode(raw []byte) (*Version, error) {
	e, err := ParseEnvelope(raw)
	if err != nil {
		return nil, err
	}
	v, err := ParseVersion(e)
	if err != nil {
		return nil, err
	}
	if err := v.Verify(); err != nil {
		return nil, err
	}
	return v, nil
}

// Encode is the JSON form of the version's envelope.
func (v *Version) Encode() ([]byte, error) { return MarshalEnvelope(v.Envelope) }

// Clock windows.
const (
	// ParkAhead is how far ahead of wall time a version's hlc or created may
	// be before it is parked.
	ParkAhead = 60 * time.Second
	// MergeAhead is the most a version may be ahead and still have its hlc
	// merged into the local clock.
	MergeAhead = 5 * time.Second
	// RequestExpiry: a request older than this at the target is `expired`.
	RequestExpiry = 24 * time.Hour
	// RequestDrop: a request version older than this is dropped everywhere.
	RequestDrop = 48 * time.Hour
)

// ClockCheck applies the receive-side clock rules to v at local time now. A
// version whose hlc or created is more than ParkAhead ahead is parked, except
// Leaves and Endorsement revocations (tombstones), which are validated and
// kept without merging. Only readings at most MergeAhead ahead are merged
// into the local HLC.
func ClockCheck(v *Version, now time.Time) (park, merge bool) {
	ahead := func(t hlc.Time, d time.Duration) bool { return hlc.TooFarAhead(t, now, d) }
	if ahead(v.HLC, ParkAhead) || ahead(v.Object.Metadata.Created, ParkAhead) {
		if v.Object.Kind == KindLeave || (v.Object.Kind == KindEndorsement && v.Deleted) {
			return false, false
		}
		return true, false
	}
	return false, !ahead(v.HLC, MergeAhead)
}

// RequestExpired reports whether a request is more than RequestExpiry behind
// the target's wall clock.
func RequestExpired(v *Version, now time.Time) bool {
	return v.HLC.Wall < now.Add(-RequestExpiry).UnixNano()
}

// RequestDroppable reports whether a request version is more than
// RequestDrop behind wall time, so it is dropped and refused on receipt.
func RequestDroppable(v *Version, now time.Time) bool {
	return v.HLC.Wall < now.Add(-RequestDrop).UnixNano()
}
