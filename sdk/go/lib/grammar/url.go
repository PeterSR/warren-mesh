package grammar

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// urlPrefix is taken in lower case only.
const urlPrefix = "warren:"

// MaxChildName is the longest child name, and the longest node name the
// daemon takes after it. selector.MaxChildName must equal it.
const MaxChildName = 24

// keyPrefix starts every node key.
const keyPrefix = "ed25519:"

// ErrServiceURLLink refuses a "[link]" part.
var ErrServiceURLLink = errors.New(`a "[link]" part is not allowed: Warren picks the route, the brackets have no effect on a dial`)

// ParseServiceURL parses "warren:service@node", one exact address to dial.
// "warren://service@node" is taken too and means the same; the bare form is
// preferred. The node is a node name, a child "<child>.<node>" or a key
// "ed25519:<base64url>". Whatever it accepts, Warren accepts as a dial target.
func ParseServiceURL(s string) (service, node string, err error) {
	service, node, err = parseServiceURL(s)
	if err != nil {
		return "", "", fmt.Errorf("URL %q: %w", s, err)
	}
	return service, node, nil
}

// ServiceURL renders an exact address as ParseServiceURL accepts it, always
// in the bare form, so a "//" URL that is written again loses the slashes.
func ServiceURL(service, node string) (string, error) {
	if err := checkExact(service, node); err != nil {
		return "", fmt.Errorf("address %q has no URL form: %w", service+"@"+node, err)
	}
	return urlPrefix + service + "@" + node, nil
}

// parseServiceURL has a case of its own only where the grammar check alone
// would not tell the user what to change.
func parseServiceURL(s string) (string, string, error) {
	// A stray space or newline from a config file is easy to miss.
	if strings.ContainsFunc(s, unicode.IsSpace) {
		return "", "", errors.New("whitespace is not allowed")
	}
	rest, ok := strings.CutPrefix(s, urlPrefix)
	switch {
	case ok:
	case len(s) >= len(urlPrefix) && strings.EqualFold(s[:len(urlPrefix)], urlPrefix):
		return "", "", fmt.Errorf("the scheme is lower case, %q", urlPrefix)
	default:
		return "", "", fmt.Errorf("missing the %q prefix", urlPrefix)
	}
	// One "//" is allowed because people write it. It does not start a URL
	// host (a key has a colon), so this is not left to net/url.
	rest = strings.TrimPrefix(rest, "//")
	switch {
	case strings.Contains(rest, "?"):
		return "", "", errors.New(`"?" is reserved, a URL takes no query and the caller passes the protocol`)
	case strings.ContainsAny(rest, "#%"):
		return "", "", errors.New(`"#" and "%" are not allowed, there is no fragment and nothing is percent encoded`)
	case strings.ContainsAny(rest, "[]"):
		return "", "", ErrServiceURLLink
	}
	service, node, ok := strings.Cut(rest, "@")
	if !ok {
		return "", "", errors.New(`missing "@", want service@node`)
	}
	return service, node, checkExact(service, node)
}

// checkExact holds the rules parsing and rendering share. The node rules
// follow what the daemon takes in X-Warren-To.
func checkExact(service, node string) error {
	switch {
	case service == "":
		return errors.New("empty service")
	case node == "":
		return errors.New("empty node")
	case strings.Contains(service, "*") || strings.Contains(node, "*"):
		return errors.New(`wildcard "*" is not allowed, a URL names one address`)
	case service == "-":
		return errors.New(`service "-" stands for a child caller, there is nothing to dial`)
	case !Service(service):
		return fmt.Errorf(`bad service %q: a service name is at most %d of a-z, 0-9, "_" and "-", starting with a-z or 0-9`, service, MaxServiceName)
	}
	if body, isKey := strings.CutPrefix(node, keyPrefix); isKey {
		// Encoding the bytes again refuses a second spelling of one key.
		b, err := base64.RawURLEncoding.DecodeString(body)
		if err != nil || len(b) != ed25519.PublicKeySize || base64.RawURLEncoding.EncodeToString(b) != body {
			return fmt.Errorf(`bad key %q, want the canonical unpadded base64url of 32 bytes (43 characters, no "=")`, node)
		}
		return nil
	}
	if child, host, dotted := strings.Cut(node, "."); dotted {
		for _, part := range []string{child, host} {
			if len(part) > MaxChildName || !DNSLabel(part) {
				return fmt.Errorf(`bad child node %q: both parts of <child>.<node> are at most %d of a-z, 0-9 and inner "-"`, node, MaxChildName)
			}
		}
		return nil
	}
	if !Label(node) {
		return fmt.Errorf(`bad node %q: a node name is at most 63 of a-z, 0-9, "_" and "-", starting with a-z or 0-9`, node)
	}
	return nil
}
