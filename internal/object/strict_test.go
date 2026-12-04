package object

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// unknown fields nested in raw JSON positions are found.
func TestUnknownFieldsInNestedRawJSON(t *testing.T) {
	k := newKey(t)
	other := newKey(t).Fingerprint()
	cases := map[string]Object{
		"distribution object spec": obj(KindDistribution, k.Fingerprint(), "d", am{"nodes": al{am{"keys": al{other}}}, "objects": al{
			am{"apiVersion": GroupWarren, "kind": "Program", "metadata": am{"name": "p"}, "spec": am{"path": "/x", "bogus": 1}}}}),
		"distribution object nested spec": obj(KindDistribution, k.Fingerprint(), "d", am{"nodes": al{am{"keys": al{other}}}, "objects": al{
			am{"apiVersion": GroupWarren, "kind": "Program", "metadata": am{"name": "p"}, "spec": am{"path": "/x", "replace": am{"nope": 1}}}}}),
		"distribution nodes": obj(KindDistribution, k.Fingerprint(), "d", am{"nodes": al{am{"keys": al{other}, "nope": 1}}, "bundles": am{"linux/amd64": am{"sha256": strings.Repeat("ab", 32)}}}),
		"secret nodes":       obj(KindSecret, k.Fingerprint(), "s", am{"nodes": al{am{"keys": al{other}, "nope": 1}}, "epoch": "AAAAAAAAAAAAAAAAAAAAAA", "recipients": al{am{"key": k.Fingerprint(), "sealed": "hpke1:x"}}}),
		"nodepolicy from":    obj(KindNodePolicy, k.Fingerprint(), "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"keys": al{other}, "nope": 1}}}}),
		"nodepolicy inbound": obj(KindNodePolicy, k.Fingerprint(), "node", am{"accept": al{}, "inbound": al{am{"address": "a@b", "nope": 1}}}),
		"service allow":      obj(KindService, k.Fingerprint(), "s", am{"program": "p", "allow": al{am{"address": "a@b", "nope": 1}}}),
		"child allow":        obj(KindChild, k.Fingerprint(), "c", am{"services": al{am{"name": "x", "allow": al{am{"address": "a@b", "nope": 1}}}}}),
		"peer rule node":     obj(KindService, k.Fingerprint(), "s", am{"program": "p", "reach": al{am{"node": am{"labels": "a=b", "nope": 1}}}}),
	}
	for name, o := range cases {
		t.Run(name, func(t *testing.T) {
			// Still a valid, relayable version ...
			if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); err != nil {
				t.Fatalf("unknown nested field made the version invalid: %v", err)
			}
			// ... that a target refuses.
			err := UnknownFields(&o)
			if !IsUnknownField(err) || errors.Is(err, ErrInvalid) {
				t.Fatalf("want unknown field, got %v", err)
			}
		})
	}
}

// keys that differ from a field only by case are refused.
func TestCaseAliasedKeysAreInvalid(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 5, false)
	for name, f := range map[string]func(m map[string]any){
		"payload Seq":  func(m map[string]any) { m["Seq"] = m["seq"]; delete(m, "seq") },
		"payload both": func(m map[string]any) { m["SEQ"] = 9 },
		"object Kind":  func(m map[string]any) { o := m["object"].(map[string]any); o["Kind"] = o["kind"]; delete(o, "kind") },
		"metadata Name": func(m map[string]any) {
			o := m["object"].(map[string]any)["metadata"].(map[string]any)
			o["Name"] = o["name"]
			delete(o, "name")
		},
		"spec Path": func(m map[string]any) {
			o := m["object"].(map[string]any)["spec"].(map[string]any)
			o["Path"] = "/other"
		},
	} {
		if _, err := ParseVersion(rewrite(t, v, f)); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A fact too (facts ignore unknown keys, never aliases).
	st := sign(t, k, obj(KindStatus, k.Fingerprint(), "node.summary", am{"state": "ok"}), 1, false)
	if _, err := ParseVersion(rewrite(t, st, func(m map[string]any) { m["object"].(map[string]any)["body"].(map[string]any)["State"] = "x" })); !errors.Is(err, ErrInvalid) {
		t.Errorf("fact body alias: %v", err)
	}
	// Envelope.
	if _, err := ParseEnvelope([]byte(`{"Payload":"x","sig":"y"}`)); !errors.Is(err, ErrInvalid) {
		t.Errorf("envelope alias: %v", err)
	}
	// Selector keys inside a spec.
	o := obj(KindNodePolicy, k.Fingerprint(), "node", am{"accept": al{am{"kinds": al{"Program"}, "from": am{"Keys": al{k.Fingerprint()}}}}})
	if _, err := Sign(k, Payload{Object: o, Seq: 1, HLC: ts(1), Mesh: testMesh}); !errors.Is(err, ErrInvalid) {
		t.Errorf("selector key alias: %v", err)
	}
	// UnknownFields is case sensitive too.
	p := obj(KindProgram, k.Fingerprint(), "p", am{"path": "/x"})
	p.Spec = json.RawMessage(`{"path":"/x","Args":["a"]}`)
	if !IsUnknownField(UnknownFields(&p)) {
		t.Error("UnknownFields accepted Args")
	}
}

// strict base64, no line breaks.
func TestBase64IsStrict(t *testing.T) {
	k := newKey(t)
	v := sign(t, k, obj(KindProgram, k.Fingerprint(), "bench", progSpec()), 1, false)
	e := v.Envelope
	// A line break inside is skipped by encoding/base64 unless refused.
	mid := len(e.Payload) / 2
	for name, bad := range map[string]string{
		"lf":      e.Payload[:mid] + "\n" + e.Payload[mid:],
		"cr":      e.Payload[:mid] + "\r" + e.Payload[mid:],
		"padding": e.Payload + "=",
	} {
		x := e
		x.Payload = bad
		if _, err := ParseVersion(x); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s payload: %v", name, err)
		}
	}
	x := e
	x.Sig = e.Sig[:10] + "\n" + e.Sig[10:]
	if _, err := ParseVersion(x); !errors.Is(err, ErrInvalid) {
		t.Errorf("sig with line break: %v", err)
	}
	// Non-zero trailing bits: a different string decoding to the same bytes.
	alpha := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	for _, field := range []string{"payload", "sig"} {
		x := e
		s := e.Sig
		if field == "payload" {
			s = e.Payload
		}
		if rem := len(s) % 4; rem != 2 && rem != 3 {
			continue // no spare bits at the end
		}
		last := strings.IndexByte(alpha, s[len(s)-1])
		alt := s[:len(s)-1] + string(alpha[last^1])
		if _, err := base64.RawURLEncoding.DecodeString(alt); err != nil {
			t.Fatalf("setup: lenient decoder refused %s", field)
		}
		if field == "payload" {
			x.Payload = alt
		} else {
			x.Sig = alt
		}
		if _, err := ParseVersion(x); err == nil {
			t.Errorf("%s with non-canonical trailing bits accepted", field)
		}
	}
	opsig := "AAAA\nAAAA"
	x = e
	x.OpSig = &opsig
	if _, err := ParseVersion(x); !errors.Is(err, ErrInvalid) {
		t.Errorf("opSig: %v", err)
	}
}

func TestSecretEpochIsStrictBase64(t *testing.T) {
	k := newKey(t)
	mk := func(epoch string) error {
		_, err := signErr2(t, k, KindSecret, "s", am{"nodes": al{am{"keys": al{k.Fingerprint()}}}, "epoch": epoch, "recipients": al{am{"key": k.Fingerprint(), "sealed": "hpke1:x"}}})
		return err
	}
	if err := mk("AAAAAAAAAAAAAAAAAAAAAA"); err != nil {
		t.Fatal(err)
	}
	for _, e := range []string{"AAAAAAAAAAA\nAAAAAAAAAAA", "AAAAAAAAAAAAAAAAAAAAA\r\nA", "AAAAAAAAAAAAAAAAAAAAAB"} {
		if err := mk(e); !errors.Is(err, ErrInvalid) {
			t.Errorf("epoch %q: %v", e, err)
		}
	}
}
