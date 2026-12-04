package object

import (
	"encoding/json"
	"reflect"
	"strings"
)

// encoding/json binds object keys to struct fields case-insensitively, so
// "Seq" would silently set Seq next to "seq". Signed bytes must have one
// meaning, so every known level is checked against the exact field tags:
// a key that matches no tag exactly but equals one ignoring case is an
// alias (invalid), and a key matching nothing is unknown.

type keyFinding struct {
	unknown []string // dotted paths of keys no field has
	alias   []string // dotted paths of keys that differ from a field only by case
}

func (f *keyFinding) merge(o keyFinding) {
	f.unknown = append(f.unknown, o.unknown...)
	f.alias = append(f.alias, o.alias...)
}

var rawMessageType = reflect.TypeOf(json.RawMessage(nil))

// rawWalkers handle json.RawMessage fields tagged `wk:"<name>"`: opaque to
// encoding/json, but with a known shape of their own.
var rawWalkers = map[string]func(raw json.RawMessage, path string) keyFinding{}

func jsonTag(f reflect.StructField) string {
	tag := f.Tag.Get("json")
	name, _, _ := strings.Cut(tag, ",")
	if name == "-" {
		return ""
	}
	if name == "" {
		return f.Name
	}
	return name
}

// walkKeys checks the keys of raw against the fields of type t, recursively.
func walkKeys(raw []byte, t reflect.Type, path string) keyFinding {
	var out keyFinding
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == rawMessageType {
		return out
	}
	trimmed := strings.TrimSpace(string(raw))
	switch t.Kind() {
	case reflect.Struct:
		if !strings.HasPrefix(trimmed, "{") {
			return out
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) != nil {
			return out
		}
		fields := map[string]reflect.StructField{}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			if n := jsonTag(f); n != "" {
				fields[n] = f
			}
		}
		for k, v := range m {
			p := k
			if path != "" {
				p = path + "." + k
			}
			if f, ok := fields[k]; ok {
				wk := f.Tag.Get("wk")
				switch {
				case wk != "" && f.Type == rawMessageType:
					out.merge(rawWalkers[wk](v, p))
				case wk != "" && f.Type.Kind() == reflect.Slice && f.Type.Elem() == rawMessageType:
					var l []json.RawMessage
					if json.Unmarshal(v, &l) == nil {
						for _, e := range l {
							out.merge(rawWalkers[wk](e, p+"[]"))
						}
					}
				default:
					out.merge(walkKeys(v, f.Type, p))
				}
				continue
			}
			aliased := false
			for n := range fields {
				if strings.EqualFold(n, k) {
					aliased = true
					break
				}
			}
			if aliased {
				out.alias = append(out.alias, p)
			} else {
				out.unknown = append(out.unknown, p)
			}
		}
	case reflect.Slice, reflect.Array:
		if !strings.HasPrefix(trimmed, "[") {
			return out
		}
		var l []json.RawMessage
		if json.Unmarshal(raw, &l) != nil {
			return out
		}
		for _, v := range l {
			out.merge(walkKeys(v, t.Elem(), path+"[]"))
		}
	case reflect.Map:
		if !strings.HasPrefix(trimmed, "{") {
			return out
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) != nil {
			return out
		}
		for _, v := range m {
			out.merge(walkKeys(v, t.Elem(), path+"{}"))
		}
	}
	return out
}

// pruneUnknown returns raw with every key removed that no field of t has
// (setting *emptied when that leaves an object with nothing),
// at every level of typed structs and slices. Selector shapes are plain
// typed values, so what is left is exactly what the selector package reads.
func pruneUnknown(raw []byte, t reflect.Type, emptied *bool) []byte {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	trimmed := strings.TrimSpace(string(raw))
	switch t.Kind() {
	case reflect.Struct:
		if !strings.HasPrefix(trimmed, "{") {
			return raw
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) != nil {
			return raw
		}
		fields := map[string]reflect.Type{}
		for i := 0; i < t.NumField(); i++ {
			if f := t.Field(i); f.IsExported() {
				if n := jsonTag(f); n != "" {
					fields[n] = f.Type
				}
			}
		}
		had := len(m)
		for k, v := range m {
			ft, ok := fields[k]
			if !ok {
				delete(m, k)
				continue
			}
			// A value emptied by pruning is dropped on its own; it must not
			// make the enclosing object count as emptied, or its other
			// (known, possibly invalid) fields would never be judged.
			var gone bool
			p := pruneUnknown(v, ft, &gone)
			if gone {
				delete(m, k)
				continue
			}
			m[k] = p
		}
		if had > 0 && len(m) == 0 {
			*emptied = true // every key was unknown: nothing left to judge
		}
		b, err := json.Marshal(m)
		if err != nil {
			return raw
		}
		return b
	case reflect.Slice:
		if !strings.HasPrefix(trimmed, "[") || t == rawMessageType {
			return raw
		}
		var l []json.RawMessage
		if json.Unmarshal(raw, &l) != nil {
			return raw
		}
		// An element left with nothing is dropped: there is nothing to judge.
		// Only a list that loses every element counts as emptied.
		kept := make([]json.RawMessage, 0, len(l))
		for i := range l {
			var gone bool
			p := pruneUnknown(l[i], t.Elem(), &gone)
			if !gone {
				kept = append(kept, p)
			}
		}
		if len(kept) == 0 && len(l) > 0 {
			*emptied = true
		}
		b, err := json.Marshal(kept)
		if err != nil {
			return raw
		}
		return b
	}
	return raw
}
