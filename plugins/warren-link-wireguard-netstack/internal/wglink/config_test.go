package wglink

import (
	"errors"
	"reflect"
	"testing"
)

func TestConfigDefaults(t *testing.T) {
	want := Config{ListenPort: 7782, AutoEndpoints: true, Keepalive: 25, MTU: 1420}
	for _, raw := range []string{"", "  ", "null", "{}"} {
		c, warns, err := ParseConfig([]byte(raw))
		if err != nil || len(warns) != 0 || !reflect.DeepEqual(c, want) {
			t.Errorf("%q: %+v, %v, %v", raw, c, warns, err)
		}
	}
}

func TestConfigValues(t *testing.T) {
	raw := `{"listenPort": 0, "endpoints": ["home.example.org:51900", "[2001:db8::1]:7782"], "autoEndpoints": false,
		"keepalive": 0, "mtu": 1280, "allowLoopbackEndpoints": true, "mode": "netstack", "key": "derived"}`
	c, warns, err := ParseConfig([]byte(raw))
	if err != nil || len(warns) != 0 {
		t.Fatal(warns, err)
	}
	want := Config{ListenPort: 0, Endpoints: []string{"home.example.org:51900", "[2001:db8::1]:7782"},
		AutoEndpoints: false, Keepalive: 0, MTU: 1280, AllowLoopbackEndpoints: true}
	if !reflect.DeepEqual(c, want) {
		t.Errorf("got %+v", c)
	}
}

func TestConfigKeepaliveBoundary(t *testing.T) {
	if c, _, err := ParseConfig([]byte(`{"keepalive": 3600}`)); err != nil || c.Keepalive != 3600 {
		t.Errorf("3600: %+v %v", c, err)
	}
	if _, _, err := ParseConfig([]byte(`{"keepalive": 3601}`)); err == nil {
		t.Error("3601 accepted")
	}
}

func TestConfigErrors(t *testing.T) {
	nine := `["a:1","a:2","a:3","a:4","a:5","a:6","a:7","a:8","a:9"]`
	tests := []struct {
		name, raw, key, msg string
	}{
		{"not an object", `[1]`, "", ""},
		{"port negative", `{"listenPort": -1}`, "listenPort", "must be from 0 to 65535"},
		{"port high", `{"listenPort": 65536}`, "listenPort", "must be from 0 to 65535"},
		{"port string", `{"listenPort": "7782"}`, "listenPort", "has the wrong type"},
		{"port fraction", `{"listenPort": 1.5}`, "listenPort", "has the wrong type"},
		{"too many endpoints", `{"endpoints": ` + nine + `}`, "endpoints", "at most 8 entries"},
		{"endpoint no port", `{"endpoints": ["host"]}`, "endpoints", ""},
		{"endpoint port 0", `{"endpoints": ["host:0"]}`, "endpoints", ""},
		{"endpoint bad host", `{"endpoints": ["a b:1"]}`, "endpoints", ""},
		{"endpoints type", `{"endpoints": "a:1"}`, "endpoints", "has the wrong type"},
		{"auto type", `{"autoEndpoints": 1}`, "autoEndpoints", "has the wrong type"},
		{"keepalive high", `{"keepalive": 3601}`, "keepalive", "must be from 0 to 3600 seconds"},
		{"keepalive negative", `{"keepalive": -1}`, "keepalive", "must be from 0 to 3600 seconds"},
		{"mtu low", `{"mtu": 1279}`, "mtu", "must be from 1280 to 1420"},
		{"mtu high", `{"mtu": 1421}`, "mtu", "must be from 1280 to 1420"},
		{"loopback type", `{"allowLoopbackEndpoints": "yes"}`, "allowLoopbackEndpoints", "has the wrong type"},
		{"mode tun", `{"mode": "tun"}`, "mode", "mode `tun` is warren-link-wireguard-tun, which is not built"},
		{"mode other", `{"mode": "x"}`, "mode", "mode `x` is not known; the only mode is netstack"},
		{"mode type", `{"mode": 1}`, "mode", "has the wrong type"},
		{"key sealed", `{"key": "sealed"}`, "key", "key: sealed needs a later version"},
		{"key other", `{"key": "x"}`, "key", "key `x` is not known; the only key mode is derived"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := ParseConfig([]byte(tc.raw))
			var ce *ConfigError
			if !errors.As(err, &ce) {
				t.Fatalf("error %v", err)
			}
			if ce.Key != tc.key || (tc.msg != "" && ce.Msg != tc.msg) {
				t.Errorf("got key %q msg %q", ce.Key, ce.Msg)
			}
			if ce.Error() == "" {
				t.Error("empty message")
			}
		})
	}
}

func TestConfigUnknownKeysWarn(t *testing.T) {
	_, warns, err := ParseConfig([]byte(`{"zeta": 1, "alpha": 2, "mtu": 1400}`))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`unknown config key "alpha" ignored`, `unknown config key "zeta" ignored`}
	if !reflect.DeepEqual(warns, want) {
		t.Errorf("warnings %q", warns)
	}
}

func TestCheckProgram(t *testing.T) {
	if err := CheckProgram("wireguard-netstack"); err != nil {
		t.Error(err)
	}
	var ce *ConfigError
	if err := CheckProgram("other"); !errors.As(err, &ce) {
		t.Errorf("error %v", err)
	}
	if ExitConfig != 2 {
		t.Error("exit code")
	}
}

func TestSharedWarning(t *testing.T) {
	for raw, warn := range map[string]bool{"": false, "null": false, "{}": false, " {} ": false, `{"a":1}`: true} {
		if got := SharedWarning([]byte(raw)) != ""; got != warn {
			t.Errorf("%q: warn %v", raw, got)
		}
	}
}

func TestConfigErrorText(t *testing.T) {
	tests := []struct{ raw, want string }{
		{`{"mode":"tun"}`, "mode `tun` is warren-link-wireguard-tun, which is not built"},
		{`{"mode":"x"}`, "mode `x` is not known; the only mode is netstack"},
		{`{"key":"sealed"}`, "key: sealed needs a later version"},
		{`{"key":"x"}`, "key `x` is not known; the only key mode is derived"},
		{`{"mtu":1}`, "mtu: must be from 1280 to 1420"},
		{`{"listenPort":"a"}`, "listenPort: has the wrong type"},
	}
	for _, tc := range tests {
		_, _, err := ParseConfig([]byte(tc.raw))
		if err == nil || err.Error() != tc.want {
			t.Errorf("%s: %v", tc.raw, err)
		}
	}
}
