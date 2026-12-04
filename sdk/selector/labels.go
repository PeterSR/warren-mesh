// Package selector parses and evaluates the selectors Warren uses to name
// services, nodes and peers: label selectors, address globs, claim globs,
// node selectors and peer rules. It does no I/O and holds only plain data.
package selector

import (
	"fmt"
	"slices"
	"strings"
)

// LabelSelector is a parsed Kubernetes-style label selector: requirements joined
// by commas, all of which must hold.
type LabelSelector []requirement

type reqOp int

const (
	opEq reqOp = iota
	opNeq
	opIn
	opNotIn
	opExists
	opNotExists
)

type requirement struct {
	key    string
	op     reqOp
	values []string
}

// IsWordChar reports whether c may appear in a label key or value.
func IsWordChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '/'
}

// ParseLabels parses `k=v`, `k==v`, `k!=v`, `k in (a,b)`, `k notin (a,b)`,
// `k` and `!k`, joined with commas. The empty selector matches everything.
func ParseLabels(s string) (LabelSelector, error) {
	var sel LabelSelector
	s = strings.TrimSpace(s)
	if s == "" {
		return sel, nil
	}
	// Split on commas outside parentheses.
	var parts []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return nil, fmt.Errorf("selector: unbalanced ) in %q", s)
			}
		case ',':
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	if depth != 0 {
		return nil, fmt.Errorf("selector: unbalanced ( in %q", s)
	}
	parts = append(parts, s[start:])
	for _, p := range parts {
		r, err := parseReq(strings.TrimSpace(p))
		if err != nil {
			return nil, err
		}
		sel = append(sel, r)
	}
	return sel, nil
}

func checkWord(w, what string) error {
	if w == "" {
		return fmt.Errorf("selector: empty %s", what)
	}
	for i := 0; i < len(w); i++ {
		if !IsWordChar(w[i]) {
			return fmt.Errorf("selector: bad character %q in %s %q", w[i], what, w)
		}
	}
	return nil
}

func parseReq(p string) (requirement, error) {
	if p == "" {
		return requirement{}, fmt.Errorf("selector: empty requirement")
	}
	if k, ok := strings.CutPrefix(p, "!"); ok {
		k = strings.TrimSpace(k)
		if err := checkWord(k, "key"); err != nil {
			return requirement{}, err
		}
		return requirement{key: k, op: opNotExists}, nil
	}
	// Scan the key.
	i := 0
	for i < len(p) && IsWordChar(p[i]) {
		i++
	}
	key, rest := p[:i], strings.TrimSpace(p[i:])
	if err := checkWord(key, "key"); err != nil {
		return requirement{}, err
	}
	switch {
	case rest == "":
		return requirement{key: key, op: opExists}, nil
	case strings.HasPrefix(rest, "!="):
		return eqReq(key, opNeq, rest[2:])
	case strings.HasPrefix(rest, "=="):
		return eqReq(key, opEq, rest[2:])
	case strings.HasPrefix(rest, "="):
		return eqReq(key, opEq, rest[1:])
	}
	for _, kw := range []struct {
		w  string
		op reqOp
	}{{"notin", opNotIn}, {"in", opIn}} {
		list, ok := strings.CutPrefix(rest, kw.w)
		if !ok {
			continue
		}
		list = strings.TrimSpace(list)
		if !strings.HasPrefix(list, "(") || !strings.HasSuffix(list, ")") {
			return requirement{}, fmt.Errorf("selector: %q needs a (list)", p)
		}
		var vals []string
		inner := strings.TrimSpace(list[1 : len(list)-1])
		if inner == "" {
			return requirement{}, fmt.Errorf("selector: empty list in %q", p)
		}
		for _, v := range strings.Split(inner, ",") {
			v = strings.TrimSpace(v)
			if v != "" {
				if err := checkWord(v, "value"); err != nil {
					return requirement{}, err
				}
			}
			vals = append(vals, v)
		}
		if len(vals) == 0 {
			return requirement{}, fmt.Errorf("selector: empty list in %q", p)
		}
		return requirement{key: key, op: kw.op, values: vals}, nil
	}
	return requirement{}, fmt.Errorf("selector: cannot parse %q", p)
}

func eqReq(key string, op reqOp, v string) (requirement, error) {
	v = strings.TrimSpace(v)
	if v != "" {
		if err := checkWord(v, "value"); err != nil {
			return requirement{}, err
		}
	}
	return requirement{key: key, op: op, values: []string{v}}, nil
}

// Matches reports whether labels satisfy every requirement. As in
// Kubernetes, `k!=v` and `k notin (...)` hold when k is absent.
func (s LabelSelector) Matches(labels map[string]string) bool {
	for _, r := range s {
		v, has := labels[r.key]
		ok := false
		switch r.op {
		case opEq:
			ok = has && v == r.values[0]
		case opNeq:
			ok = !has || v != r.values[0]
		case opIn:
			ok = has && slices.Contains(r.values, v)
		case opNotIn:
			ok = !has || !slices.Contains(r.values, v)
		case opExists:
			ok = has
		case opNotExists:
			ok = !has
		}
		if !ok {
			return false
		}
	}
	return true
}

// String renders the selector in canonical form: requirements joined by
// commas with no spaces. Parsing the result gives an equal selector.
func (s LabelSelector) String() string {
	parts := make([]string, 0, len(s))
	for _, r := range s {
		switch r.op {
		case opEq:
			parts = append(parts, r.key+"="+r.values[0])
		case opNeq:
			parts = append(parts, r.key+"!="+r.values[0])
		case opIn:
			parts = append(parts, r.key+" in ("+strings.Join(r.values, ",")+")")
		case opNotIn:
			parts = append(parts, r.key+" notin ("+strings.Join(r.values, ",")+")")
		case opExists:
			parts = append(parts, r.key)
		case opNotExists:
			parts = append(parts, "!"+r.key)
		}
	}
	return strings.Join(parts, ",")
}
