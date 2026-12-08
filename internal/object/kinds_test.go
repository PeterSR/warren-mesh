package object

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestWriterTable(t *testing.T) {
	a, b := "ed25519:A", "ed25519:B"
	type c struct {
		kind          string
		scope, signer string
		role          Role
		err           bool
	}
	cases := []c{
		{KindProgram, a, a, RoleCommitted, false},
		{KindProgram, a, b, RoleRequest, false},
		{KindExternalProgram, a, b, RoleRequest, false},
		{KindService, a, a, RoleCommitted, false},
		{KindChild, a, b, RoleRequest, false},
		{KindLink, a, b, RoleRequest, false},
		{KindAdmission, a, a, RoleCommitted, false},
		{KindSupervisor, a, b, RoleRequest, false},
		{KindStoreAccess, a, b, RoleRequest, false},
		{KindNodePolicy, a, b, RoleRequest, false},
		{KindNode, a, a, RoleCommitted, false},
		{KindDistribution, a, a, RoleWish, false},
		{KindDistribution, a, b, 0, true},
		{KindRollout, a, b, 0, true},
		{KindSecret, a, b, 0, true},
		{KindServiceName, a, b, 0, true},
		{KindServiceName, a, a, RoleWish, false},
		{KindEndorsement, a, a, RoleFact, false},
		{KindEndorsement, a, b, 0, true},
		{KindLeave, a, a, RoleFact, false},
		{KindLeave, a, b, 0, true},
		{KindStatus, a, a, RoleFact, false},
		{KindStatus, a, b, 0, true},
		{"Nope", a, a, 0, true},
	}
	for _, c := range cases {
		r, err := Classify(c.kind, c.scope, c.signer)
		if (err != nil) != c.err || r != c.role {
			t.Errorf("%s scope=%s signer=%s: %v %v", c.kind, c.scope, c.signer, r, err)
		}
	}
}

func TestGroups(t *testing.T) {
	for _, k := range []string{KindLink, KindAdmission, KindSupervisor, KindStoreAccess} {
		if g, _ := Group(k); g != GroupPlugin {
			t.Errorf("%s group %s", k, g)
		}
	}
	for _, k := range []string{KindProgram, KindExternalProgram, KindService, KindChild, KindNodePolicy, KindNode,
		KindDistribution, KindRollout, KindSecret, KindServiceName, KindEndorsement, KindLeave, KindStatus} {
		if g, _ := Group(k); g != GroupWarren {
			t.Errorf("%s group %s", k, g)
		}
	}
	if len(Kinds()) != 17 {
		t.Errorf("kinds %d", len(Kinds()))
	}
	// A known kind in the wrong group is invalid, not unknown.
	k := newKey(t)
	o := obj(KindLink, k.Fingerprint(), "l", map[string]any{"program": "p"})
	o.APIVersion = GroupWarren
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong group: %v", err)
	}
}

func TestNames(t *testing.T) {
	long24 := strings.Repeat("a", 24)
	cases := []struct {
		kind, name string
		ok         bool
	}{
		{KindProgram, "bench", true},
		{KindProgram, "warren", true},
		{KindProgram, long24, true},
		{KindProgram, long24 + "a", false},
		{KindProgram, "-a", false},
		{KindProgram, "a-", false},
		{KindProgram, "A", false},
		{KindProgram, "a_b", false},
		{KindProgram, "a.b", false},
		{KindProgram, "", false},
		{KindProgram, "0", true},
		{KindDistribution, strings.Repeat("a", 63), true},
		{KindDistribution, strings.Repeat("a", 64), false},
		{KindRollout, strings.Repeat("a", 30), true},
		{KindNodePolicy, "node", true},
		{KindNodePolicy, "other", false},
		{KindNode, "node", true},
		{KindNode, "x", false},
		{KindLeave, "node", true},
		{KindLeave, "x", false},
		{KindEndorsement, strings.Repeat("a", 32), true},
		{KindEndorsement, strings.Repeat("a", 31), false},
		{KindEndorsement, strings.Repeat("A", 32), false},
		{KindEndorsement, strings.Repeat("1", 32), false}, // not base32
		{KindStatus, "node.summary", true},
		{KindStatus, "program.bench", true},
		{KindStatus, "x.notes.session", true},
		{KindStatus, "x.notes", false},
		{KindStatus, "frob.x", false},
		{KindStatus, "distribution.d." + strings.Repeat("a", 32), true},
		{KindStatus, "distribution.d." + strings.Repeat("a", 31), false},
		{KindStatus, "refused.program-bench", true},
		{KindStatus, "node.a.b.c", false},
		{KindStatus, "node.A", false},
		{KindStatus, "node.", false},
		{KindStatus, "node." + strings.Repeat("a", 64), false},
		{"Nope", "x", false},
	}
	for _, c := range cases {
		if err := ValidName(c.kind, c.name); (err == nil) != c.ok {
			t.Errorf("%s %q: %v", c.kind, c.name, err)
		}
	}
	// The per-part limits keep every valid Status name under 128 bytes.
	if _, err := ParseStatusName("x." + strings.Repeat("p", 24) + "." + strings.Repeat("n", 63) + "." + strings.Repeat("a", 32)); err != nil {
		t.Errorf("longest name refused: %v", err)
	}
	sn, _ := ParseStatusName("x.notes.session." + strings.Repeat("b", 32))
	if sn.Warren() || sn.Program != "notes" || sn.Name != "session" || sn.UID == "" {
		t.Errorf("%+v", sn)
	}
	sn, _ = ParseStatusName("node.summary")
	if !sn.Warren() || sn.Prefix != "node" {
		t.Errorf("%+v", sn)
	}
	if !ValidLocalMeshName("home") || ValidLocalMeshName(strings.Repeat("a", 17)) || ValidLocalMeshName("A") {
		t.Error("local mesh name")
	}
}

func TestParseKeyAndDigest(t *testing.T) {
	id := Identity{KindProgram, "ed25519:abc", "bench"}
	got, err := ParseKey(id.Key())
	if err != nil || got != id {
		t.Fatalf("%v %v", got, err)
	}
	for _, bad := range []string{"", "a/b", "a/b/c/d", "//", "a//c"} {
		if _, err := ParseKey(bad); err == nil {
			t.Errorf("%q", bad)
		}
	}
	d := DigestOf([]byte("x"))
	p, err := ParseDigest(d.String())
	if err != nil || p != d {
		t.Fatal("digest round trip")
	}
	for _, bad := range []string{"", "sha256:", "sha256:AB", strings.ToUpper(d.String()), "md5:" + strings.Repeat("a", 32), "sha256:" + strings.Repeat("g", 64)} {
		if _, err := ParseDigest(bad); err == nil {
			t.Errorf("digest %q", bad)
		}
	}
}

// spec cases: kind, node-scoped unless stated, spec value, whether valid.
func TestSpecValidation(t *testing.T) {
	k := newKey(t)
	other := newKey(t).Fingerprint()
	self := k.Fingerprint()
	hex64 := strings.Repeat("ab", 32)
	epoch := "AAAAAAAAAAAAAAAAAAAAAA" // 16 bytes
	dist := DigestOf([]byte("d")).String()
	type m = map[string]any
	type l = []any
	cases := []struct {
		name string
		kind string
		obj  string
		spec any
		ok   bool
	}{
		{"program path", KindProgram, "p", m{"path": "/x"}, true},
		{"program artifact", KindProgram, "p", m{"artifact": "sha256:" + hex64}, true},
		{"program neither", KindProgram, "p", m{}, false},
		{"program both", KindProgram, "p", m{"path": "/x", "artifact": "sha256:" + hex64}, false},
		{"program bad artifact", KindProgram, "p", m{"artifact": "sha256:zz"}, false},
		{"program full", KindProgram, "p", m{"path": "/x", "args": l{"a"}, "env": m{"A": "b"}, "workdir": "/", "restart": "always",
			"stopTimeout": "20s", "replace": m{"ready": "socket", "grace": "5s"}, "enabled": false,
			"secrets": l{m{"name": "tok", "from": other, "as": "file", "onChange": "notify"}}}, true},
		{"program bad ready", KindProgram, "p", m{"path": "/x", "replace": m{"ready": "never"}}, false},
		{"program bad timeout", KindProgram, "p", m{"path": "/x", "stopTimeout": "soon"}, false},
		{"program negative timeout", KindProgram, "p", m{"path": "/x", "stopTimeout": "-1s"}, false},
		{"program longest timeout", KindProgram, "p", m{"path": "/x", "stopTimeout": "10m"}, true},
		{"program too long timeout", KindProgram, "p", m{"path": "/x", "stopTimeout": "10m1s"}, false},
		{"program overflowing timeout", KindProgram, "p", m{"path": "/x", "stopTimeout": "2562047h"}, false},
		{"program longest grace", KindProgram, "p", m{"path": "/x", "replace": m{"grace": "24h"}}, true},
		{"program too long grace", KindProgram, "p", m{"path": "/x", "replace": m{"grace": "24h0m1s"}}, false},
		{"program bad env", KindProgram, "p", m{"path": "/x", "env": m{"A=B": "c"}}, false},
		{"program dup secret", KindProgram, "p", m{"path": "/x", "secrets": l{
			m{"name": "a", "from": other, "as": "file"}, m{"name": "a", "from": other, "as": "env"}}}, false},
		{"program secret bad from", KindProgram, "p", m{"path": "/x", "secrets": l{m{"name": "a", "from": "bob", "as": "file"}}}, false},
		{"program secret bad as", KindProgram, "p", m{"path": "/x", "secrets": l{m{"name": "a", "from": other, "as": "pipe"}}}, false},
		{"program wrong type", KindProgram, "p", m{"path": 5}, false},
		{"program not object", KindProgram, "p", l{}, false},
		{"external", KindExternalProgram, "e", m{}, true},
		{"service", KindService, "s", m{"program": "p", "protocols": l{"session/1"}, "allow": l{"notes@*"}, "inbound": "raw", "serviceName": strings.Repeat("a", 32)}, true},
		{"service no program", KindService, "s", m{}, false},
		{"service bad inbound", KindService, "s", m{"program": "p", "inbound": "x"}, false},
		{"service short serviceName", KindService, "s", m{"program": "p", "serviceName": "notes#7Qk2"}, false},
		{"service empty allow entry", KindService, "s", m{"program": "p", "allow": l{""}}, false},
		{"child", KindChild, "c", m{"services": l{m{"name": "session", "protocols": l{"session/1"}}}, "reach": l{"notes@server"}}, true},
		{"child dup service", KindChild, "c", m{"services": l{m{"name": "a"}, m{"name": "a"}}}, false},
		{"link", KindLink, "l", m{"program": "p", "priority": 50, "config": m{"a": 1}}, true},
		{"link negative priority", KindLink, "l", m{"program": "p", "priority": -1}, false},
		{"link config array", KindLink, "l", m{"program": "p", "config": l{}}, false},
		{"link shared", KindLink, "l", m{"program": "p", "config": m{"a": 1}, "shared": m{"b": 2}}, true},
		{"link shared array", KindLink, "l", m{"program": "p", "shared": l{}}, false},
		{"link shared string", KindLink, "l", m{"program": "p", "shared": "x"}, false},
		{"link shared too large", KindLink, "l", m{"program": "p", "shared": m{"x": strings.Repeat("a", MaxLinkSection)}}, false},
		{"link config too large", KindLink, "l", m{"program": "p", "config": m{"x": strings.Repeat("a", MaxLinkSection)}}, false},
		{"admission", KindAdmission, "a", m{"program": "p", "timeout": "10s"}, true},
		{"admission 30s", KindAdmission, "a", m{"program": "p", "timeout": "30s"}, true},
		{"admission over cap", KindAdmission, "a", m{"program": "p", "timeout": "61s"}, false},
		{"service named warren", KindService, "warren", m{"program": "p"}, false},
		{"service named admin", KindService, "admin", m{"program": "p"}, false},
		{"child service named warren", KindChild, "c", m{"services": []m{{"name": "warren"}}}, false},
		{"admission bad timeout", KindAdmission, "a", m{"program": "p", "timeout": "x"}, false},
		{"supervisor", KindSupervisor, "s", m{"program": "p"}, true},
		{"storeaccess", KindStoreAccess, "s", m{"program": "p", "read": l{"Program"}, "write": l{"Status"}, "apply": true, "children": true, "keys": true, "secrets": true}, true},
		{"storeaccess write program", KindStoreAccess, "s", m{"program": "p", "write": l{"Program"}}, false},
		{"storeaccess read unknown", KindStoreAccess, "s", m{"program": "p", "read": l{"Nope"}}, false},
		{"nodepolicy empty", KindNodePolicy, "node", m{"accept": l{}}, true},
		{"nodepolicy no accept", KindNodePolicy, "node", m{}, false},
		{"nodepolicy keys", KindNodePolicy, "node", m{"accept": l{m{"name": "admin", "kinds": l{"*"}, "from": m{"keys": l{other}}}}, "listen": false, "relay": true}, true},
		{"nodepolicy star endorsed", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"*"}, "from": m{"endorsed": "member"}}}}, false},
		{"nodepolicy star mixed", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"*", "Program"}, "from": m{"keys": l{other}}}}}, false},
		{"nodepolicy nodepolicy endorsed", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"NodePolicy"}, "from": m{"endorsed": "member"}}}}, false},
		{"nodepolicy program endorsed", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"Program", "logs", "status"}, "from": m{"endorsed": "member"}}}}, true},
		{"nodepolicy dup name", KindNodePolicy, "node", m{"accept": l{
			m{"name": "a", "kinds": l{"Program"}, "from": m{"keys": l{other}}}, m{"name": "a", "kinds": l{"Service"}, "from": m{"keys": l{other}}}}}, false},
		{"nodepolicy bad name", KindNodePolicy, "node", m{"accept": l{m{"name": "A b", "kinds": l{"Program"}, "from": m{"keys": l{other}}}}}, false},
		{"nodepolicy status kind", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"Status"}, "from": m{"keys": l{other}}}}}, false},
		{"nodepolicy no from keys", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"Program"}, "from": m{"platform": "linux/amd64"}}}}, false},
		{"nodepolicy no kinds", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{}, "from": m{"keys": l{other}}}}}, false},
		{"nodepolicy dup kind", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"Program", "Program"}, "from": m{"keys": l{other}}}}}, false},
		{"nodepolicy bad key", KindNodePolicy, "node", m{"accept": l{m{"kinds": l{"Program"}, "from": m{"keys": l{"bob"}}}}}, false},
		{"node", KindNode, "node", m{"labels": m{"a": "b"}, "logLevel": "debug", "trust": m{"keys": l{other}}}, true},
		{"node bad level", KindNode, "node", m{"logLevel": "loud"}, false},
		{"node bad trust", KindNode, "node", m{"trust": m{"keys": l{"x"}}}, false},
		{"distribution objects", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "version": "1", "objects": l{
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p"}, "spec": m{"path": "/x"}}}, "rollout": "none",
			"adopt": l{m{"kind": "Program", "name": "q", "base": dist}}}, true},
		{"distribution bundles", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "bundles": m{"linux/amd64": m{"sha256": hex64, "format": 1}}}, true},
		{"distribution both", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "bundles": m{"linux/amd64": m{"sha256": hex64}}, "objects": l{
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p"}, "spec": m{"path": "/x"}}}}, false},
		{"distribution neither", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}}, false},
		{"distribution no nodes", KindDistribution, "d", m{"bundles": m{"linux/amd64": m{"sha256": hex64}}}, false},
		{"distribution bad platform", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "bundles": m{"linux": m{"sha256": hex64}}}, false},
		{"distribution bad bundle hash", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "bundles": m{"linux/amd64": m{"sha256": "abc"}}}, false},
		{"distribution NodePolicy object", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "objects": l{
			m{"apiVersion": GroupWarren, "kind": "NodePolicy", "metadata": m{"name": "node"}, "spec": m{"accept": l{}}}}}, false},
		{"distribution object with scope", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "objects": l{
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p", "scope": other}, "spec": m{"path": "/x"}}}}, false},
		{"distribution object with uid", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "objects": l{
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p", "uid": strings.Repeat("a", 32)}, "spec": m{"path": "/x"}}}}, false},
		{"distribution object invalid spec", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "objects": l{
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p"}, "spec": m{}}}}, false},
		{"distribution dup object", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "objects": l{
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p"}, "spec": m{"path": "/x"}},
			m{"apiVersion": GroupWarren, "kind": "Program", "metadata": m{"name": "p"}, "spec": m{"path": "/y"}}}}, false},
		{"distribution plugin object", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "objects": l{
			m{"apiVersion": GroupPlugin, "kind": "Link", "metadata": m{"name": "l"}, "spec": m{"program": "p"}}}}, true},
		{"distribution adopt bad base", KindDistribution, "d", m{"nodes": l{m{"keys": l{other}}}, "bundles": m{"linux/amd64": m{"sha256": hex64}}, "adopt": l{m{"kind": "Program", "name": "q", "base": "none"}}}, false},
		{"rollout", KindRollout, "d", m{"distribution": dist, "waves": l{l{other}}, "healthy": m{"running": "30s", "present": l{"svc"}}, "onFailure": "rollback", "skip": l{other}}, true},
		{"rollout bad digest", KindRollout, "d", m{"distribution": "x"}, false},
		{"rollout bad on failure", KindRollout, "d", m{"distribution": dist, "onFailure": "explode"}, false},
		{"rollout key twice", KindRollout, "d", m{"distribution": dist, "waves": l{l{other}, l{other}}}, false},
		{"rollout empty wave", KindRollout, "d", m{"distribution": dist, "waves": l{l{}}}, false},
		{"secret", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "programs": l{"p"}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:abc"}, m{"key": other, "sealed": "hpke1:def"}}, "data": m{"tok": "aesgcm1:xyz"}}, true},
		{"secret no creator", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": other, "sealed": "hpke1:abc"}}}, false},
		{"secret bad epoch", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": "AAAA", "recipients": l{m{"key": self, "sealed": "hpke1:abc"}}}, false},
		{"secret bad sealed", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "abc"}}}, false},
		{"secret bad data", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{"t": "plain"}}, false},
		{"secret bad data name", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{"a/b": "aesgcm1:x"}}, false},
		{"secret dot value", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{"..": "aesgcm1:x"}}, false},
		{"secret hidden value", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{".env": "aesgcm1:x"}}, false},
		{"secret value case", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{"Key": "aesgcm1:x", "key": "aesgcm1:y"}}, false},
		{"secret value space", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{"a b": "aesgcm1:x"}}, false},
		{"secret value names", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}}, "data": m{"cert.pem": "aesgcm1:x", "DB_PASSWORD": "aesgcm1:y", "a-b": "aesgcm1:z"}}, true},
		{"secret dup recipient", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{m{"key": self, "sealed": "hpke1:a"}, m{"key": self, "sealed": "hpke1:b"}}}, false},
		{"secret no recipients", KindSecret, "s", m{"nodes": l{m{"keys": l{other}}}, "epoch": epoch, "recipients": l{}}, false},
		{"servicename", KindServiceName, "notes", m{}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scope := self
			o := obj(c.kind, scope, c.obj, c.spec)
			_, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh})
			if (err == nil) != c.ok {
				t.Fatalf("ok=%v err=%v", c.ok, err)
			}
			if err != nil && !errors.Is(err, ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}
}

func TestUnknownFields(t *testing.T) {
	k := newKey(t)
	spec := map[string]any{"path": "/x", "extra": 1}
	o := obj(KindProgram, k.Fingerprint(), "p", spec)
	// Stored and relayed: valid as a version.
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatalf("unknown spec field made the version invalid: %v", err)
	}
	err := UnknownFields(&o)
	if !IsUnknownField(err) || !errors.Is(err, ErrUnknownField) {
		t.Fatalf("want unknown field, got %v", err)
	}
	var uf *UnknownFieldError
	if !errors.As(err, &uf) || uf.Field != "extra" {
		t.Fatalf("field %+v", uf)
	}
	// Nested unknown fields count.
	n := obj(KindProgram, k.Fingerprint(), "p", map[string]any{"path": "/x", "replace": map[string]any{"ready": "socket", "nope": 1}})
	if !IsUnknownField(UnknownFields(&n)) {
		t.Fatal("nested unknown field not found")
	}
	// A known-clean spec is fine, a type error is invalid not unknown.
	c := obj(KindProgram, k.Fingerprint(), "p", progSpec())
	if err := UnknownFields(&c); err != nil {
		t.Fatal(err)
	}
	bad := obj(KindProgram, k.Fingerprint(), "p", map[string]any{"path": 5})
	if err := UnknownFields(&bad); IsUnknownField(err) || !errors.Is(err, ErrInvalid) {
		t.Fatalf("type error: %v", err)
	}
	// Facts ignore unknown fields everywhere.
	st := obj(KindStatus, k.Fingerprint(), "node.summary", map[string]any{"state": "ok", "future": []int{1}})
	if err := UnknownFields(&st); err != nil {
		t.Fatalf("fact: %v", err)
	}
	if _, err := Sign(k, Payload{Object: st, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatalf("fact with unknown field: %v", err)
	}
	// Unknown top-level and metadata fields are fine in a fact (ignored) but
	// invalid in a wish (see TestPayloadValidation).
	stv := sign(t, k, st, 2, false)
	e := rewrite(t, stv, func(m map[string]any) { m["object"].(map[string]any)["extra"] = 1 })
	if _, err := ParseVersion(e); err != nil {
		t.Fatalf("fact with unknown object field: %v", err)
	}
	e = rewrite(t, stv, func(m map[string]any) { m["object"].(map[string]any)["metadata"].(map[string]any)["extra"] = 1 })
	if _, err := ParseVersion(e); err != nil {
		t.Fatalf("fact with unknown metadata field: %v", err)
	}
	// ExternalProgram and ServiceName take an empty spec only.
	ep := obj(KindExternalProgram, k.Fingerprint(), "e", map[string]any{"x": 1})
	if !IsUnknownField(UnknownFields(&ep)) {
		t.Fatal("ExternalProgram unknown field")
	}
	if UnknownFields(&Object{Kind: "Nope"}) != ErrUnknownKind {
		t.Fatal("unknown kind")
	}
}

func TestFactBodies(t *testing.T) {
	k := newKey(t)
	self := k.Fingerprint()
	sub := newKey(t).Fingerprint()
	end := func(claim string, mut func(m map[string]any)) error {
		body := map[string]any{"subject": sub, "claim": claim, "expires": nil}
		if mut != nil {
			mut(body)
		}
		_, err := Sign(k, Payload{Object: obj(KindEndorsement, self, EndorsementName(sub, claim), body), Seq: 1, HLC: ts(1), Mesh: testMesh})
		return err
	}
	for _, c := range []string{"member", "operator", "label:env=prod", "label:k=", "ServiceName:" + strings.Repeat("a", 32)} {
		if err := end(c, nil); err != nil {
			t.Errorf("claim %q: %v", c, err)
		}
	}
	if err := end("name", func(m map[string]any) { m["value"] = "server" }); err != nil {
		t.Errorf("name claim: %v", err)
	}
	if err := end("member", func(m map[string]any) {
		m["name"] = "server"
		m["via"] = "invite"
		m["expires"] = "2027-01-01T00:00:00Z"
	}); err != nil {
		t.Errorf("member with name: %v", err)
	}
	for name, f := range map[string]func() error{
		"bad claim":       func() error { return end("admin", nil) },
		"bad label":       func() error { return end("label:novalue", nil) },
		"servicename len": func() error { return end("ServiceName:abc", nil) },
		"name no value":   func() error { return end("name", nil) },
		"name bad value":  func() error { return end("name", func(m map[string]any) { m["value"] = "A B" }) },
		"bad expires":     func() error { return end("member", func(m map[string]any) { m["expires"] = "tomorrow" }) },
		"bad subject":     func() error { return end("member", func(m map[string]any) { m["subject"] = "x" }) },
		"bad member name": func() error { return end("member", func(m map[string]any) { m["name"] = "A" }) },
		"name mismatch": func() error {
			body := map[string]any{"subject": sub, "claim": "member"}
			_, err := Sign(k, Payload{Object: obj(KindEndorsement, self, EndorsementName(sub, "operator"), body), Seq: 1, HLC: ts(1), Mesh: testMesh})
			return err
		},
	} {
		if err := f(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Endorsement name is base32 of sha256(subject 0x1f claim)[:20].
	if n := EndorsementName(sub, "member"); len(n) != 32 || !IsBase32ID(n) {
		t.Errorf("endorsement name %q", n)
	}
	// Endorsement body accessors.
	v := sign(t, k, obj(KindEndorsement, self, EndorsementName(sub, "member"), map[string]any{"subject": sub, "claim": "member", "name": "server", "expires": "2027-01-01T00:00:00Z"}), 1, false)
	b, err := v.EndorsementBody()
	if err != nil || b.Name != "server" {
		t.Fatal(err, b)
	}
	if _, ok := b.ExpiresAt(); !ok {
		t.Error("expiry")
	}
	if !v.IsSecurity("someone else") {
		t.Error("member endorsement is security content")
	}
	lab := sign(t, k, obj(KindEndorsement, self, EndorsementName(sub, "label:a=b"), map[string]any{"subject": sub, "claim": "label:a=b"}), 1, false)
	if lab.IsSecurity("someone else") || !lab.IsSecurity(self) {
		t.Error("label endorsement security content only when own")
	}

	// Leave: seq 1, never tombstoned, inventory bounds.
	inv := []string{DigestOf([]byte("a")).String()}
	lo := obj(KindLeave, self, "node", map[string]any{"inventory": inv})
	if _, err := Sign(k, Payload{Object: lo, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatal(err)
	}
	if _, err := Sign(k, Payload{Object: lo, Seq: 2, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("leave seq 2: %v", err)
	}
	if _, err := Sign(k, Payload{Object: tomb(lo), Seq: 1, HLC: ts(1), Mesh: testMesh, Deleted: true}); !errors.Is(err, ErrInvalid) {
		t.Errorf("leave tombstone: %v", err)
	}
	many := make([]string, MaxLeaveInventory+1)
	for i := range many {
		many[i] = DigestOf([]byte{byte(i), byte(i >> 8)}).String()
	}
	lo = obj(KindLeave, self, "node", map[string]any{"inventory": many[:MaxLeaveInventory]})
	if _, err := Sign(k, Payload{Object: lo, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Errorf("2000 inventory: %v", err)
	}
	lo = obj(KindLeave, self, "node", map[string]any{"inventory": many})
	if _, err := Sign(k, Payload{Object: lo, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("2001 inventory: %v", err)
	}
	lo = obj(KindLeave, self, "node", map[string]any{"inventory": []string{inv[0], inv[0]}})
	if _, err := Sign(k, Payload{Object: lo, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("duplicate inventory: %v", err)
	}
	lv := sign(t, k, obj(KindLeave, self, "node", map[string]any{"inventory": inv}), 1, false)
	if lb, err := lv.LeaveBody(); err != nil || len(lb.Inventory) != 1 {
		t.Fatal(err)
	}

	// Status.
	for name, body := range map[string]map[string]any{
		"ok":          {"state": "running"},
		"with digest": {"state": "x", "subject": DigestOf([]byte("a")).String()},
		"no state":    {},
		"bad subject": {"state": "x", "subject": "abc"},
	} {
		_, err := Sign(k, Payload{Object: obj(KindStatus, self, "program.bench", body), Seq: 1, HLC: ts(1), Mesh: testMesh})
		if (err == nil) != (name == "ok" || name == "with digest") {
			t.Errorf("status %s: %v", name, err)
		}
	}
	// Facts must carry a body, not a spec.
	so := obj(KindStatus, self, "program.bench", map[string]any{"state": "x"})
	so.Spec, so.Body = so.Body, nil
	if _, err := Sign(k, Payload{Object: so, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("status with spec: %v", err)
	}
}

func TestWritersRejectedAtParse(t *testing.T) {
	k, other := newKey(t), newKey(t)
	// A Distribution signed by someone other than its scope is invalid.
	o := obj(KindDistribution, other.Fingerprint(), "d", map[string]any{"nodes": map[string]any{}, "bundles": map[string]any{"linux/amd64": map[string]any{"sha256": strings.Repeat("ab", 32)}}})
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("foreign Distribution: %v", err)
	}
	// A request (node-scoped, other signer) is a valid version.
	r := sign(t, k, obj(KindProgram, other.Fingerprint(), "p", progSpec()), 1, false)
	if r.Role() != RoleRequest {
		t.Fatalf("role %v", r.Role())
	}
}

func TestRequestShape(t *testing.T) {
	k, target := newKey(t), newKey(t)
	mkReq := func(ann map[string]string, owners []Owner) *Version {
		o := obj(KindProgram, target.Fingerprint(), "p", progSpec())
		o.Metadata.Annotations = ann
		o.Metadata.Owners = owners
		return sign(t, k, o, 1, false)
	}
	d := DigestOf([]byte("x")).String()
	good := []map[string]string{
		{AnnBase: BaseNone},
		{AnnBase: d},
		{AnnBase: d, AnnGuard: "x", "other": "y"},
	}
	for _, a := range good {
		if err := CheckRequestShape(mkReq(a, nil)); err != nil {
			t.Errorf("%v: %v", a, err)
		}
	}
	for _, a := range []map[string]string{
		nil,
		{AnnBase: "garbage"},
		{AnnBase: BaseNone, AnnBy: "x"},
		{AnnBase: BaseNone, AnnRequest: d},
		{AnnBase: BaseNone, AnnBundle: "x"},
		{AnnBase: BaseNone, "warren/new": "x"},
	} {
		if err := CheckRequestShape(mkReq(a, nil)); err == nil {
			t.Errorf("accepted %v", a)
		}
	}
	own := []Owner{{KindDistribution, k.Fingerprint(), "d", strings.Repeat("a", 32)}}
	if err := CheckRequestShape(mkReq(map[string]string{AnnBase: BaseNone}, own)); err == nil {
		t.Error("owners accepted on a request")
	}
	// Committed versions may carry the reserved annotations; the shape check
	// applies to requests only.
	c := obj(KindProgram, target.Fingerprint(), "p", progSpec())
	c.Metadata.Annotations = map[string]string{AnnBy: k.Fingerprint(), AnnRequest: d}
	cv := sign(t, target, c, 1, false)
	if err := CheckRequestShape(cv); err == nil {
		t.Error("shape check on committed version")
	}
	base, none, err := mkReq(map[string]string{AnnBase: BaseNone}, nil).RequestBase()
	if err != nil || !none || !base.IsZero() {
		t.Error("base none")
	}
	base, none, err = mkReq(map[string]string{AnnBase: d}, nil).RequestBase()
	if err != nil || none || base.String() != d {
		t.Error("base digest")
	}
}

func TestOwnersValidation(t *testing.T) {
	k := newKey(t)
	o := obj(KindProgram, k.Fingerprint(), "p", progSpec())
	o.Metadata.Owners = []Owner{{KindDistribution, k.Fingerprint(), "d", strings.Repeat("a", 32)}}
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatal(err)
	}
	bad := []Owner{{"Nope", k.Fingerprint(), "d", strings.Repeat("a", 32)}}
	o.Metadata.Owners = bad
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Fatal("bad owner kind")
	}
	o.Metadata.Owners = []Owner{{KindDistribution, k.Fingerprint(), "d", "short"}}
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Fatal("bad owner uid")
	}
}

func TestUIDChanged(t *testing.T) {
	k := newKey(t)
	a := sign(t, k, obj(KindProgram, k.Fingerprint(), "p", progSpec()), 1, false)
	o := obj(KindProgram, k.Fingerprint(), "p", progSpec())
	o.Metadata.Created = ts(500)
	o.Metadata.UID = UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, o.Metadata.Created)
	b := sign(t, k, o, 2, false)
	if !UIDChanged(a, b) || UIDChanged(a, a) {
		t.Fatal("UIDChanged")
	}
}

func TestCanonicalKey(t *testing.T) {
	k := newKey(t).Fingerprint()
	if err := CanonicalKey(k); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "ed25519:", k + "A", k[:len(k)-1], "rsa:" + k[8:], strings.ToUpper(k)} {
		if CanonicalKey(bad) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestNonCanonicalKeyTrailingBits(t *testing.T) {
	k := newKey(t).Fingerprint()
	alphabet := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, k[len(k)-1])
	alt := k[:len(k)-1] + string(alphabet[last^1]) // flips an unused low bit
	if alt == k {
		t.Fatal("setup")
	}
	if CanonicalKey(alt) == nil {
		t.Fatal("non-canonical base64 accepted as a key")
	}
}

// the selector package decides selector validity.
func TestSelectorIntegration(t *testing.T) {
	k := newKey(t)
	self, other := k.Fingerprint(), newKey(t).Fingerprint()
	hex64 := strings.Repeat("ab", 32)
	dist := func(nodes any, objs ...any) am {
		d := am{"nodes": nodes}
		if len(objs) == 0 {
			d["bundles"] = am{"linux/amd64": am{"sha256": hex64}}
		} else {
			d["objects"] = objs
		}
		return d
	}
	svc := func(allow any) am {
		return am{"apiVersion": GroupWarren, "kind": "Service", "metadata": am{"name": "s"}, "spec": am{"program": "p", "allow": allow}}
	}
	cases := []struct {
		name string
		kind string
		obj  string
		spec any
		ok   bool
	}{
		{"accept keys", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"*"}, "from": am{"keys": al{other}}}}}, true},
		{"accept star with platform", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"*"}, "from": am{"keys": al{other}, "platform": "linux/*"}}}}, false},
		{"accept program with platform narrowing", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"endorsed": "member", "platform": "linux/*"}}}}, true},
		{"accept names", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"names": al{"pi"}}}}}, false},
		{"accept labels", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"labels": "a=b"}}}}, false},
		{"accept string form", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": "*"}}}, false},
		{"accept by rule", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"endorsed": "label:a=b", "by": "rule:admin"}}}}, false},
		{"accept endorsed name claim", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"endorsed": "name"}}}}, false},
		{"accept endorsed wildcard", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"endorsed": "*"}}}}, false},
		{"accept bad rule name", KindNodePolicy, "node", am{"accept": al{am{"name": "A B", "kinds": al{"Program"}, "from": am{"keys": al{other}}}}}, false},
		{"inbound peer rules", KindNodePolicy, "node", am{"accept": al{}, "inbound": al{"notes@*", am{"labels": "a=b"}}}, true},
		{"inbound object", KindNodePolicy, "node", am{"accept": al{}, "inbound": am{"labels": "a=b"}}, false},
		{"inbound empty rule", KindNodePolicy, "node", am{"accept": al{}, "inbound": al{am{}}}, false},
		{"dist keys", KindDistribution, "d", dist(al{am{"keys": al{other}}}), true},
		{"dist endorsed", KindDistribution, "d", dist(al{am{"endorsed": "member"}, am{"keys": al{other}}}), true},
		{"dist names", KindDistribution, "d", dist(al{am{"names": al{"pi"}}}), false},
		{"dist labels string", KindDistribution, "d", dist(al{"form=server"}), false},
		{"dist star", KindDistribution, "d", dist(al{"*"}), false},
		{"dist object not list", KindDistribution, "d", dist(am{"keys": al{other}}), false},
		{"dist empty list", KindDistribution, "d", dist(al{}), false},
		{"dist by rule", KindDistribution, "d", dist(al{am{"endorsed": "label:a=b", "by": "rule:admin"}}), false},
		{"dist by key", KindDistribution, "d", dist(al{am{"endorsed": "label:a=b", "by": other}}), true},
		{"dist ServiceName prefix", KindDistribution, "d", dist(al{am{"endorsed": "ServiceName:abc"}}), false},
		{"secret by rule", KindSecret, "s", am{"nodes": al{am{"endorsed": "label:a=b", "by": "rule:x"}}, "epoch": "AAAAAAAAAAAAAAAAAAAAAA", "recipients": al{am{"key": self, "sealed": "hpke1:x"}}}, false},
		{"secret keys", KindSecret, "s", am{"nodes": al{am{"keys": al{other}}}, "epoch": "AAAAAAAAAAAAAAAAAAAAAA", "recipients": al{am{"key": self, "sealed": "hpke1:x"}}}, true},
		{"service by rule node-scoped", KindService, "s", am{"program": "p", "allow": al{am{"node": am{"endorsed": "label:a=b", "by": "rule:admin"}}}}, true},
		{"service allow bad address", KindService, "s", am{"program": "p", "allow": al{"not an address"}}, false},
		{"service allow empty rule", KindService, "s", am{"program": "p", "allow": al{am{}}}, false},
		{"service allow object", KindService, "s", am{"program": "p", "allow": am{"address": "a@b"}}, false},
		{"service reach map", KindService, "s", am{"program": "p", "reach": al{am{"name": "notes", "protocol": "http"}}}, true},
		{"child allow rules", KindChild, "c", am{"services": al{am{"name": "x", "allow": al{"notes@*", am{"verified": true}}}}, "reach": al{"notes@server"}}, true},
		{"dist object service by rule refused (mesh scoped)", KindDistribution, "d", dist(al{am{"keys": al{other}}},
			svc(al{am{"node": am{"endorsed": "label:a=b", "by": "rule:admin"}}})), false},
		{"dist object service plain", KindDistribution, "d", dist(al{am{"keys": al{other}}}, svc(al{"notes@*"})), true},
		{"dist object service bad rule", KindDistribution, "d", dist(al{am{"keys": al{other}}}, svc(al{am{}})), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Sign(k, Payload{Object: obj(c.kind, self, c.obj, c.spec), Seq: 1, HLC: ts(1), Mesh: testMesh})
			if (err == nil) != c.ok {
				t.Fatalf("ok=%v err=%v", c.ok, err)
			}
			if err != nil && !errors.Is(err, ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}
}

func TestClaimGrammarMatchesSelector(t *testing.T) {
	uid := strings.Repeat("a", 32)
	for c, want := range map[string]bool{
		"member": true, "name": true, "operator": true,
		"label:env=prod": true, "label:k=": true, "label:a.b/c-d_e=v.1": true,
		"label:env": false, "label:=v": false, "label:a b=c": false, "label:a=b c": false, "label:a=b=c": false,
		"label:k=*": false, "label:*=v": false,
		"ServiceName:" + uid: true, "ServiceName:" + uid + "x": false, "ServiceName:ABC": false, "ServiceName:": false,
		"admin": false, "": false,
	} {
		if got := ValidClaim(c); got != want {
			t.Errorf("ValidClaim(%q) = %v", c, got)
		}
	}
}

// An unknown key must not switch the semantic checks off.
func TestUnknownSelectorKeysStillValidate(t *testing.T) {
	k := newKey(t)
	self, other := k.Fingerprint(), newKey(t).Fingerprint()
	hex64 := strings.Repeat("ab", 32)
	bad := []struct {
		name string
		kind string
		obj  string
		spec any
	}{
		{"accept star labels", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"*"}, "from": am{"labels": "a=b", "zzz": 1}}}}},
		{"accept names", KindNodePolicy, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"names": al{"pi"}, "zzz": 1}}}}},
		{"inbound bad address", KindNodePolicy, "node", am{"accept": al{}, "inbound": al{am{"address": "not an address", "zzz": 1}}}},
		{"service rule node names", KindService, "s", am{"program": "p", "allow": al{am{"node": am{"endorsed": "label:a=b", "by": "bad by", "zzz": 1}}}}},
		{"dist names", KindDistribution, "d", am{"nodes": al{am{"names": al{"pi"}, "zzz": 1}}, "bundles": am{"linux/amd64": am{"sha256": hex64}}}},
		{"secret by rule", KindSecret, "s", am{"nodes": al{am{"endorsed": "label:a=b", "by": "rule:x", "zzz": 1}}, "epoch": "AAAAAAAAAAAAAAAAAAAAAA", "recipients": al{am{"key": self, "sealed": "hpke1:x"}}}},
	}
	for _, c := range bad {
		o := obj(c.kind, self, c.obj, c.spec)
		if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", c.name, err)
		}
	}
	// A clean selector with an unknown key stays valid and is reported unknown.
	o := obj(KindNodePolicy, self, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"keys": al{other}, "zzz": 1}}}})
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatalf("valid selector with an unknown key refused: %v", err)
	}
	if !IsUnknownField(UnknownFields(&o)) {
		t.Fatal("unknown key not reported")
	}
}

// A selector whose keys are all unknown is valid and reported, not invalid.
func TestUnknownOnlySelectorNotInvalid(t *testing.T) {
	k := newKey(t)
	self, other := k.Fingerprint(), newKey(t).Fingerprint()
	cases := map[string]Object{
		"accept from": obj(KindNodePolicy, self, "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"zzz": 1}}}}),
		"inbound":     obj(KindNodePolicy, self, "node", am{"accept": al{}, "inbound": al{am{"zzz": 1}}}),
		"dist nodes":  obj(KindDistribution, self, "d", am{"nodes": al{am{"zzz": 1}}, "bundles": am{"linux/amd64": am{"sha256": strings.Repeat("ab", 32)}}}),
		"service":     obj(KindService, self, "s", am{"program": "p", "allow": al{am{"zzz": 1}, "notes@*"}}),
		"nested node": obj(KindService, self, "s", am{"program": "p", "reach": al{am{"address": "a@b", "node": am{"zzz": 1}}}}),
	}
	for name, o := range cases {
		if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if !IsUnknownField(UnknownFields(&o)) {
			t.Errorf("%s: not reported", name)
		}
	}
	// The other elements are still judged.
	o := obj(KindService, self, "s", am{"program": "p", "allow": al{am{"zzz": 1}, am{"address": "not an address"}}})
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("bad sibling rule: %v", err)
	}
	_ = other
}

// An invalid sibling field is judged even when a nested selector is all unknown.
func TestInvalidSiblingOfUnknownSelector(t *testing.T) {
	k := newKey(t)
	self := k.Fingerprint()
	rule := am{"address": "not an address", "node": am{"zzz": 1}}
	cases := map[string]Object{
		"allow":   obj(KindService, self, "s", am{"program": "p", "allow": al{rule}}),
		"reach":   obj(KindService, self, "s", am{"program": "p", "reach": al{rule}}),
		"inbound": obj(KindNodePolicy, self, "node", am{"accept": al{}, "inbound": al{rule}}),
		"child":   obj(KindChild, self, "c", am{"services": al{am{"name": "x", "allow": al{rule}}}}),
	}
	for name, o := range cases {
		if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", name, err)
		}
	}
	// With a valid sibling the unknown nested selector is just reported.
	ok := obj(KindService, self, "s", am{"program": "p", "allow": al{am{"address": "a@b", "node": am{"zzz": 1}}}})
	if _, err := Sign(k, Payload{Object: ok, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
		t.Fatal(err)
	}
	if !IsUnknownField(UnknownFields(&ok)) {
		t.Fatal("not reported")
	}
}

func TestCapStatusDetailSurvivesAJSONRoundTrip(t *testing.T) {
	cases := map[string]string{
		"two-byte character across the bound":   strings.Repeat("a", 4095) + "\u00e9tail",
		"three-byte character across the bound": strings.Repeat("a", 4094) + "\u20actail",
		"four-byte character across the bound":  strings.Repeat("a", 4093) + "\U0001F600tail",
		"controls that grow when escaped":       strings.Repeat("\x01", 5000),
		"invalid bytes that grow as U+FFFD":     strings.Repeat("\xff", 3000),
		"quotes and angle brackets":             strings.Repeat("<\"&", 3000),
		"short":                                 "short",
	}
	for name, in := range cases {
		got := CapStatusDetail(in)
		raw, err := json.Marshal(StatusBody{State: "failed", Detail: got})
		if err != nil {
			t.Fatal(err)
		}
		var back StatusBody
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		if back.Detail != got || len(back.Detail) > MaxStatusDetail || !utf8.ValidString(back.Detail) {
			t.Errorf("%s: %d bytes cut, %d after a round trip, valid %v", name, len(got), len(back.Detail), utf8.ValidString(back.Detail))
		}
		if err := checkStatus(nil, &back); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if !strings.HasPrefix(strings.ToValidUTF8(in, "\uFFFD"), got) {
			t.Errorf("%s: the cut is not a prefix", name)
		}
	}
	if got := CapStatusDetail(strings.Repeat("a", 4095) + "\u00e9"); len(got) != 4095 {
		t.Errorf("a character that does not fit stays out whole: %d bytes", len(got))
	}
}

// FitStatus shrinks in a fixed order and always leaves a Status that checks.
func TestFitStatusShrinksInOrder(t *testing.T) {
	status := func(body any) Object {
		raw, _ := json.Marshal(body)
		return Object{APIVersion: GroupWarren, Kind: KindStatus, Metadata: Metadata{Scope: "s", Name: "program.web"}, Body: raw}
	}
	big := strings.Repeat("x", 4000)
	small := map[string]any{"state": "running", "instances": []map[string]any{{"instance": "i1", "state": "running", "error": "e"}}}
	if o, was := FitStatus(status(small)); was != 0 || !strings.Contains(string(o.Body), `"error":"e"`) {
		t.Fatalf("a small Status was changed: %d %s", was, o.Body)
	}
	// 1: instance detail goes, the instances stay.
	many := make([]map[string]any, 100)
	for i := range many {
		many[i] = map[string]any{"program": "web", "instance": fmt.Sprint("i", i), "state": "running", "restarts": i, "error": big, "digest": "d"}
	}
	o, was := FitStatus(status(map[string]any{"state": "running", "lastExit": map[string]any{"reason": big}, "instances": many}))
	var one struct {
		Instances []map[string]any `json:"instances"`
		LastExit  any              `json:"lastExit"`
	}
	if err := json.Unmarshal(o.Body, &one); was == 0 || err != nil || len(one.Instances) != 100 || one.Instances[7]["error"] != nil || one.Instances[7]["instance"] != "i7" || one.LastExit != nil {
		t.Fatalf("step 1: %d %v %d", was, err, len(o.Body))
	}
	// 2: a list is cut and says how many went.
	lists := make([]string, 200)
	for i := range lists {
		lists[i] = strings.Repeat("y", 2000)
	}
	o, _ = FitStatus(status(map[string]any{"state": "running", "policy": map[string]any{"accept": lists}}))
	var two struct {
		Policy struct {
			Accept  []string `json:"accept"`
			Omitted int      `json:"acceptOmitted"`
		} `json:"policy"`
	}
	if err := json.Unmarshal(o.Body, &two); err != nil || len(two.Policy.Accept) != shrunkListLen || two.Policy.Omitted != 200-shrunkListLen {
		t.Fatalf("step 2: %v %d %d", err, len(two.Policy.Accept), two.Policy.Omitted)
	}
	// 3: a field that cannot be cut leaves the state and a note.
	o, _ = FitStatus(status(map[string]any{"state": "failed", "since": "t", "blob": strings.Repeat("z", 300<<10)}))
	var three StatusBody
	if err := json.Unmarshal(o.Body, &three); err != nil || three.State != "failed" || !strings.Contains(three.Detail, "shrunk") {
		t.Fatalf("step 3: %v %+v", err, three)
	}
	for _, f := range []Object{o} {
		var b StatusBody
		_ = json.Unmarshal(f.Body, &b)
		if err := checkStatus(&f, &b); err != nil || len(f.Body) > StatusBodyBudget {
			t.Fatalf("a shrunk Status does not check: %v", err)
		}
	}
	// Not a state, not a Status: nothing to keep, still signable.
	o, _ = FitStatus(status(map[string]any{"state": strings.Repeat("q", 300<<10)}))
	if err := json.Unmarshal(o.Body, &three); err != nil || three.State != "unknown" {
		t.Fatalf("%v %q", err, three.State)
	}
}

func TestFitStatusAddsToAnOmittedCount(t *testing.T) {
	links := make([]map[string]any, 250)
	for i := range links {
		links[i] = map[string]any{"name": "l", "address": strings.Repeat("a", 1200)}
	}
	raw, _ := json.Marshal(map[string]any{"state": "running", "links": links, "linksOmitted": 50})
	o, was := FitStatus(Object{APIVersion: GroupWarren, Kind: KindStatus, Metadata: Metadata{Scope: "s", Name: "node.summary"}, Body: raw})
	var b struct {
		Links   []any `json:"links"`
		Omitted int   `json:"linksOmitted"`
	}
	if err := json.Unmarshal(o.Body, &b); was == 0 || err != nil || len(b.Links) != shrunkListLen || b.Omitted != 50+250-shrunkListLen {
		t.Fatalf("%v: %d links, %d omitted", err, len(b.Links), b.Omitted)
	}
}

// Every step ends in a body that checks as a Status; one that does not falls
// through to the next, and the size is the one signing encodes.
func TestFitStatusResultAlwaysChecks(t *testing.T) {
	check := func(name string, o Object) {
		t.Helper()
		var b StatusBody
		if err := json.Unmarshal(o.Body, &b); err != nil || checkStatus(&o, &b) != nil || signedSize(o.Body) > StatusBodyBudget {
			t.Fatalf("%s: %q does not check (%v)", name, o.Body[:min(len(o.Body), 80)], err)
		}
	}
	st := func(raw []byte) Object {
		return Object{APIVersion: GroupWarren, Kind: KindStatus, Metadata: Metadata{Scope: "s", Name: "program.web"}, Body: raw}
	}
	inst := make([]map[string]any, 100)
	for i := range inst {
		inst[i] = map[string]any{"instance": "i", "state": "running", "current": i == 0, "error": strings.Repeat("e", 3000)}
	}
	raw, _ := json.Marshal(map[string]any{"state": "running", "since": strings.Repeat("9", 100), "instances": inst})
	o, _ := FitStatus(st(raw))
	check("long since", o)
	o, _ = FitStatus(st([]byte(`"` + strings.Repeat("z", 200<<10) + `"`)))
	check("not an object", o)
	// Step 1 keeps the current mark.
	raw, _ = json.Marshal(map[string]any{"state": "running", "instances": inst})
	o, _ = FitStatus(st(raw))
	var kept struct {
		Instances []map[string]any `json:"instances"`
	}
	if json.Unmarshal(o.Body, &kept); len(kept.Instances) != 100 || kept.Instances[0]["current"] != true {
		t.Fatalf("the current mark was dropped: %v", kept.Instances[0])
	}
	// Raw '<' is six bytes once signing escapes it.
	raw = []byte(`{"state":"running","x":"` + strings.Repeat("<", 100<<10) + `"}`)
	if len(raw) > StatusBodyBudget {
		t.Fatal("the probe is over the budget as written")
	}
	o, was := FitStatus(st(raw))
	check("escaped", o)
	if was == 0 {
		t.Fatal("a body that signs over the limit was left as it was")
	}
}

// Every kind says how it is named and shown on a command line, and no name
// is taken by two kinds.
func TestEveryKindHasPrinting(t *testing.T) {
	seen := map[string]string{}
	for _, k := range Kinds() {
		p, ok := PrintOf(k)
		if !ok {
			t.Errorf("%s has no printing", k)
			continue
		}
		names := append([]string{strings.ToLower(k), p.Plural, p.Singular}, p.Short...)
		for _, n := range names {
			if other, dup := seen[n]; dup && other != k {
				t.Errorf("%q names %s and %s", n, other, k)
			}
			seen[n] = k
			if got, ok := ResolveKind(n); !ok || got != k {
				t.Errorf("%q resolves to %q, want %s", n, got, k)
			}
		}
		for _, c := range p.Columns {
			if c.Header == "" || !strings.HasPrefix(c.Path, ".spec.") && !strings.HasPrefix(c.Path, ".body.") {
				t.Errorf("%s column %+v", k, c)
				continue
			}
			if !pathInType(reflect.TypeOf(kinds[k].spec()), strings.Split(c.Path[len(".spec."):], ".")) {
				t.Errorf("%s column %s: %s is not a field of %T", k, c.Header, c.Path, kinds[k].spec())
			}
		}
	}
	if len(printing) != len(Kinds()) {
		t.Errorf("printing names %d kinds, %d are registered", len(printing), len(Kinds()))
	}
}

// pathInType reports whether a dotted path of json names is a field of t.
func pathInType(t reflect.Type, path []string) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if len(path) == 0 {
		return true
	}
	if t.Kind() != reflect.Struct {
		return false
	}
	for i := 0; i < t.NumField(); i++ {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		if name == path[0] {
			return pathInType(t.Field(i).Type, path[1:])
		}
	}
	return false
}
