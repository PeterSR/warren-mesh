package object

import (
	"encoding/json"
	"errors"
	"reflect"
)

// Validate checks a parsed version's structure: payload fields, keys,
// timestamps, seq range, names, uid, the writer table, tombstone shape, and
// the per-kind structure of its spec or body. Unknown spec fields are not an
// error here (see UnknownFields).
func (v *Version) Validate() error {
	if err := CanonicalKey(v.Signer); err != nil {
		return err
	}
	if !IsBase32ID(v.Mesh) {
		return invalidf("mesh id %q", v.Mesh)
	}
	if v.Seq < 1 || v.Seq > MaxSeq {
		return invalidf("seq %d outside 1..2^40", v.Seq)
	}
	if v.HLC.IsZero() {
		return invalidf("hlc is zero")
	}
	return v.Object.validate(v.Signer, v.Deleted, v.Seq)
}

func (o *Object) validate(signer string, deleted bool, seq uint64) error {
	def, ok := kinds[o.Kind]
	if !ok {
		return ErrUnknownKind
	}
	if o.APIVersion != def.group {
		if o.APIVersion == GroupWarren || o.APIVersion == GroupPlugin {
			return invalidf("%s belongs to %s, not %q", o.Kind, def.group, o.APIVersion)
		}
		return ErrUnknownKind
	}
	m := &o.Metadata
	if err := ValidName(o.Kind, m.Name); err != nil {
		return err
	}
	if err := CanonicalKey(m.Scope); err != nil {
		return err
	}
	if m.Created.IsZero() {
		return invalidf("created is zero")
	}
	if m.UID != UID(o.Kind, m.Scope, m.Name, m.Created) {
		return invalidf("uid does not match kind, scope, name and created")
	}
	if _, err := Classify(o.Kind, m.Scope, signer); err != nil {
		return err
	}
	for k := range m.Annotations {
		if k == "" {
			return invalidf("empty annotation key")
		}
	}
	for k := range m.Labels {
		if k == "" {
			return invalidf("empty label key")
		}
	}
	if err := validateOwners(m.Owners); err != nil {
		return err
	}
	if o.Kind == KindLeave && (deleted || seq != 1) {
		return invalidf("a Leave has seq 1 and is never tombstoned")
	}
	if deleted {
		if len(o.Spec) > 0 || len(o.Body) > 0 || len(m.Labels) > 0 || len(m.Owners) > 0 {
			return invalidf("a tombstone holds only apiVersion, kind and metadata name, scope, created, uid, annotations")
		}
		return nil
	}
	if raw := specOrBody(o); len(raw) > 0 && def.spec != nil {
		if f := walkKeys(raw, reflect.TypeOf(def.spec()), ""); len(f.alias) > 0 {
			return invalidf("%s: key %q differs from a field only by case", o.Kind, f.alias[0])
		}
	}
	if def.fact {
		if len(o.Spec) > 0 || len(o.Body) == 0 {
			return invalidf("%s needs a body and no spec", o.Kind)
		}
		return def.check(o, o.Body)
	}
	if len(o.Body) > 0 || len(o.Spec) == 0 {
		return invalidf("%s needs a spec and no body", o.Kind)
	}
	return def.check(o, o.Spec)
}

func validateOwners(os []Owner) error {
	if len(os) > 8 {
		return invalidf("more than 8 owners")
	}
	for _, ow := range os {
		if !Known(ow.Kind) {
			return invalidf("owner kind %q", ow.Kind)
		}
		if err := ValidName(ow.Kind, ow.Name); err != nil {
			return err
		}
		if err := CanonicalKey(ow.Scope); err != nil {
			return err
		}
		if !IsBase32ID(ow.UID) {
			return invalidf("owner uid %q", ow.UID)
		}
	}
	return nil
}

// UnknownFields reports whether the object's spec has fields this binary
// does not know, anywhere in the spec. It returns an error wrapping
// ErrUnknownField naming the first one; a type error wraps ErrInvalid. Facts
// and tombstones never report unknown fields: they are ignored. Operator
// input (`warren apply`) is refused on this error, and a target refuses to
// commit a request or act on a mesh-scoped wish that has it.
func UnknownFields(o *Object) error {
	def, ok := kinds[o.Kind]
	if !ok {
		return ErrUnknownKind
	}
	if def.fact || len(o.Spec) == 0 {
		return nil
	}
	return unknownIn(def, o.Spec)
}

func unknownIn(def *kindDef, spec json.RawMessage) error {
	// A type error is invalid, not unknown.
	if err := decodeLenient(spec, def.spec()); err != nil {
		return invalidf("spec: %v", err)
	}
	f := walkKeys(spec, reflect.TypeOf(def.spec()), "")
	if all := append(f.unknown, f.alias...); len(all) > 0 {
		// Case-only differences count as unknown too: field names are exact.
		return &UnknownFieldError{Field: all[0]}
	}
	return nil
}

// UnknownFieldError names a spec field this binary does not know.
type UnknownFieldError struct{ Field string }

func (e *UnknownFieldError) Error() string { return "unknown field " + e.Field }

// Is makes errors.Is(err, ErrUnknownField) true.
func (e *UnknownFieldError) Is(t error) bool { return t == ErrUnknownField }

// IsUnknownField reports whether err is an unknown-field refusal.
func IsUnknownField(err error) bool { return errors.Is(err, ErrUnknownField) }

func specOrBody(o *Object) json.RawMessage {
	if len(o.Spec) > 0 {
		return o.Spec
	}
	return o.Body
}
