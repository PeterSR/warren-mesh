package wglink

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Defaults and limits of the Link's config section.
const (
	DefaultListenPort = 7782
	DefaultKeepalive  = 25
	DefaultMTU        = 1420
	MinMTU            = 1280
	MaxKeepalive      = 3600
	MaxEndpoints      = 8
)

// Config is this node's Link config section, with defaults filled in.
type Config struct {
	ListenPort             int      // UDP port, 0 for an ephemeral one
	Endpoints              []string // host:port, advertised before interface addresses
	AutoEndpoints          bool
	Keepalive              int // seconds, 0 off
	MTU                    int
	AllowLoopbackEndpoints bool
}

// DefaultConfig is the config of a node with no section at all.
func DefaultConfig() Config {
	return Config{ListenPort: DefaultListenPort, AutoEndpoints: true, Keepalive: DefaultKeepalive, MTU: DefaultMTU}
}

// ConfigError is a refused configuration. The plugin exits ExitConfig on it.
type ConfigError struct {
	Key string // the config key, empty when the fault is not in a key
	Msg string
}

func (e *ConfigError) Error() string {
	if e.Key == "" || strings.HasPrefix(e.Msg, e.Key) {
		return e.Msg
	}
	return e.Key + ": " + e.Msg
}

func bad(key, format string, args ...any) *ConfigError {
	return &ConfigError{Key: key, Msg: fmt.Sprintf(format, args...)}
}

// CheckProgram refuses a Program name other than the plugin's own: its peers
// find its advert only under that name.
func CheckProgram(name string) error {
	if name != Program {
		return &ConfigError{Msg: fmt.Sprintf("this plugin must run as Program %s; its peers find it only under that name (it runs as %q)", Program, name)}
	}
	return nil
}

// ParseConfig reads the config section. raw may be empty or null. It returns
// the config, one warning per unknown key (sorted), and a *ConfigError for the
// first refused value (keys are checked in a fixed order).
func ParseConfig(raw []byte) (Config, []string, error) {
	c := DefaultConfig()
	fields := map[string]json.RawMessage{}
	if t := bytes.TrimSpace(raw); len(t) > 0 && !bytes.Equal(t, []byte("null")) {
		if err := json.Unmarshal(t, &fields); err != nil {
			return c, nil, bad("", "config is not an object of keys: %v", err)
		}
	}
	known := map[string]bool{"listenPort": true, "endpoints": true, "autoEndpoints": true, "keepalive": true,
		"mtu": true, "allowLoopbackEndpoints": true, "mode": true, "key": true}
	var warns []string
	for k := range fields {
		if !known[k] {
			warns = append(warns, fmt.Sprintf("unknown config key %q ignored", k))
		}
	}
	sort.Strings(warns)

	get := func(key string, to any) *ConfigError {
		v, ok := fields[key]
		if !ok {
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(v))
		dec.DisallowUnknownFields()
		if err := dec.Decode(to); err != nil {
			return bad(key, "has the wrong type")
		}
		return nil
	}
	var mode, key string
	checks := []func() *ConfigError{
		func() *ConfigError { return get("mode", &mode) },
		func() *ConfigError {
			switch mode {
			case "", "netstack":
				return nil
			case "tun":
				return bad("mode", "mode `tun` is warren-link-wireguard-tun, which is not built")
			}
			return bad("mode", "mode `%s` is not known; the only mode is netstack", mode)
		},
		func() *ConfigError { return get("key", &key) },
		func() *ConfigError {
			switch key {
			case "", "derived":
				return nil
			case "sealed":
				return bad("key", "key: sealed needs a later version")
			}
			return bad("key", "key `%s` is not known; the only key mode is derived", key)
		},
		func() *ConfigError { return get("listenPort", &c.ListenPort) },
		func() *ConfigError {
			if c.ListenPort < 0 || c.ListenPort > 65535 {
				return bad("listenPort", "must be from 0 to 65535")
			}
			return nil
		},
		func() *ConfigError { return get("endpoints", &c.Endpoints) },
		func() *ConfigError {
			if len(c.Endpoints) > MaxEndpoints {
				return bad("endpoints", "at most %d entries", MaxEndpoints)
			}
			for _, e := range c.Endpoints {
				if _, err := splitHostPort(e); err != nil {
					return bad("endpoints", "%q: %v", e, err)
				}
			}
			return nil
		},
		func() *ConfigError { return get("autoEndpoints", &c.AutoEndpoints) },
		func() *ConfigError { return get("keepalive", &c.Keepalive) },
		func() *ConfigError {
			if c.Keepalive < 0 || c.Keepalive > MaxKeepalive {
				return bad("keepalive", "must be from 0 to %d seconds", MaxKeepalive)
			}
			return nil
		},
		func() *ConfigError { return get("mtu", &c.MTU) },
		func() *ConfigError {
			if c.MTU < MinMTU || c.MTU > DefaultMTU {
				return bad("mtu", "must be from %d to %d", MinMTU, DefaultMTU)
			}
			return nil
		},
		func() *ConfigError { return get("allowLoopbackEndpoints", &c.AllowLoopbackEndpoints) },
	}
	for _, f := range checks {
		if err := f(); err != nil {
			return DefaultConfig(), warns, err
		}
	}
	return c, warns, nil
}

// SharedWarning is the warning for a non-empty shared section, which v1 does
// not use. It is empty when there is nothing to warn about.
func SharedWarning(raw []byte) string {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) || bytes.Equal(t, []byte("{}")) {
		return ""
	}
	return "the shared section is not used by this version and is ignored"
}
