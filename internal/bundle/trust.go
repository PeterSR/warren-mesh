package bundle

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"aead.dev/minisign"

	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/semver"
)

// releaseKeys are the minisign public keys of Warren releases compiled into
// the source. It stays empty: release builds inject their keys through
// trustedReleaseKeys instead.
var releaseKeys = []string{}

// trustedReleaseKeys is set by release builds with
//
//	-ldflags "-X github.com/warren-mesh/warren-mesh/internal/bundle.trustedReleaseKeys=<k1>,<k2>"
//
// to the public keys the release trusts, separated by commas, each a
// minisign public key line or Warren's `ed25519:<base64url>` form. The
// release workflow builds it from the numbered public keys its repository
// variables select (RELEASING.md). Rotation: a release
// signed by key N trusts N and N+1, so binaries one release behind can
// verify the release that N+1 signs alone. A build without it (a developer
// build) trusts no release key; a dev key made with `warren preset keygen`
// is trusted through --trust-key or Node trust.keys.
var trustedReleaseKeys string

// ReleaseKeys lists the compiled-in release keys.
func ReleaseKeys() []string {
	out := append([]string(nil), releaseKeys...)
	for _, k := range strings.Split(trustedReleaseKeys, ",") {
		if k = strings.TrimSpace(k); k != "" {
			out = append(out, k)
		}
	}
	return out
}

// TrustKey is one key a signature may come from: the raw Ed25519 public
// key. Minisign key ids are hints only and are not part of the trust.
type TrustKey [ed25519.PublicKeySize]byte

// String is the key in Warren's key form, `ed25519:<base64url>`, which is
// how Node `trust.keys` lists it.
func (k TrustKey) String() string { return nodekey.Fingerprint(ed25519.PublicKey(k[:])) }

// ParseTrustKey reads a trust key: Warren's `ed25519:<base64url>` form, a
// minisign public key line (base64, optionally with its untrusted comment
// line), or the contents of a minisign .pub file.
func ParseTrustKey(s string) (TrustKey, error) {
	var k TrustKey
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "ed25519:") {
		pub, err := nodekey.ParseFingerprint(s)
		if err != nil || nodekey.Fingerprint(pub) != s {
			return k, fmt.Errorf("trust key %q is not a canonical ed25519 key", s)
		}
		copy(k[:], pub)
		return k, nil
	}
	var pk minisign.PublicKey
	if err := pk.UnmarshalText([]byte(s)); err != nil {
		return k, fmt.Errorf("trust key: %v", err)
	}
	raw, err := base64.StdEncoding.DecodeString(lastLine(s))
	if err != nil || len(raw) != 42 {
		return k, errors.New("trust key: malformed minisign key")
	}
	copy(k[:], raw[10:])
	return k, nil
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

// Trust is a set of keys whose signatures are accepted.
type Trust struct {
	keys []TrustKey
}

// NewTrust builds a trust set from the compiled-in release keys (when
// release is true) and extra keys (`--trust-key`, Node `trust.keys`).
func NewTrust(release bool, extra ...string) (*Trust, error) {
	t := &Trust{}
	all := extra
	if release {
		all = append(ReleaseKeys(), extra...)
	}
	for _, s := range all {
		k, err := ParseTrustKey(s)
		if err != nil {
			return nil, err
		}
		t.keys = append(t.keys, k)
	}
	return t, nil
}

// Len is the number of trusted keys.
func (t *Trust) Len() int {
	if t == nil {
		return 0
	}
	return len(t.keys)
}

// Verify checks a minisign signature of message against every trusted key
// and returns the key that made it. The signature's key id is only a hint
// and is copied into each candidate, so a key is trusted for what it is,
// not for the id a signer claims. Both the message signature and the
// trusted-comment signature must hold.
func (t *Trust) Verify(message, sig []byte) (TrustKey, error) {
	var s minisign.Signature
	if err := s.UnmarshalText(sig); err != nil {
		return TrustKey{}, invalidf("signature: %v", err)
	}
	if t == nil {
		return TrustKey{}, invalidf("signature by no trusted key")
	}
	for _, k := range t.keys {
		pk, err := minisignKey(k, s.KeyID)
		if err != nil {
			return TrustKey{}, err
		}
		if minisign.Verify(pk, message, sig) {
			return k, nil
		}
	}
	return TrustKey{}, invalidf("signature by no trusted key")
}

func minisignKey(k TrustKey, id uint64) (minisign.PublicKey, error) {
	var raw [42]byte
	binary.LittleEndian.PutUint16(raw[:2], minisign.EdDSA)
	binary.LittleEndian.PutUint64(raw[2:10], id)
	copy(raw[10:], k[:])
	var pk minisign.PublicKey
	err := pk.UnmarshalText([]byte(base64.StdEncoding.EncodeToString(raw[:])))
	return pk, err
}

// Sign makes a minisign signature of message with a minisign private key
// (its unencrypted text form). The trusted comment names the bundle, so a
// signature also reads as what it is for.
func Sign(privateKey []byte, message []byte, comment string) ([]byte, error) {
	var pk minisign.PrivateKey
	if err := pk.UnmarshalText(privateKey); err != nil {
		return nil, err
	}
	return minisign.SignWithComments(pk, message, comment, "warren bundle signature"), nil
}

// GenerateKey makes a minisign key pair: the public key line and the
// unencrypted private key text.
func GenerateKey() (public string, private []byte, err error) {
	pub, priv, err := minisign.GenerateKey(nil)
	if err != nil {
		return "", nil, err
	}
	private, err = priv.MarshalText()
	return pub.String(), private, err
}

// Want is what a caller asked for. A verified manifest must match it.
type Want struct {
	Name, Version, Platform string
}

func (h *Header) matches(w Want) error {
	switch {
	case w.Name != "" && h.Name != w.Name:
		return invalidf("bundle is %q, %q was asked for", h.Name, w.Name)
	case w.Version != "" && h.Version != w.Version:
		return invalidf("bundle version %s, %s was asked for", h.Version, w.Version)
	case w.Platform != "" && !h.HasPlatform(w.Platform):
		return invalidf("bundle is not for %s", w.Platform)
	}
	return nil
}

// VerifyPreset checks a preset: a warren.yaml and its detached minisign
// signature. The signature must come from a trusted key; then the manifest
// is parsed, must be a header carrying only objects (no files can come with
// it), and must match want. One verifier serves install, burrow and
// self-update.
func VerifyPreset(manifest, sig []byte, trust *Trust, want Want) (*Manifest, TrustKey, error) {
	if len(manifest) > MaxManifest {
		return nil, TrustKey{}, invalidf("preset of %d bytes, at most %d", len(manifest), MaxManifest)
	}
	signer, err := trust.Verify(manifest, sig)
	if err != nil {
		return nil, TrustKey{}, err
	}
	m, err := ParseManifest(map[string][]byte{ManifestName: manifest})
	if err != nil {
		return nil, TrustKey{}, err
	}
	if err := m.Header.matches(want); err != nil {
		return nil, TrustKey{}, err
	}
	for _, o := range m.Objects {
		if o.Kind == "Program" {
			var ps struct {
				Path    string `json:"path"`
				Workdir string `json:"workdir"`
			}
			if err := json.Unmarshal(o.Spec, &ps); err != nil {
				return nil, TrustKey{}, invalidf("preset Program/%s: %v", o.Metadata.Name, err)
			}
			if m.Header.Classify(ps.Path) == PathInvalid || m.Header.Classify(ps.Workdir) == PathInvalid {
				return nil, TrustKey{}, invalidf("preset Program/%s has a path rooted but not absolute on every platform", o.Metadata.Name)
			}
		}
		if o.Kind == "Program" && relativePath(&m.Header, o.Spec) {
			return nil, TrustKey{}, invalidf("preset Program/%s names a bundle path; a preset carries only artifacts", o.Metadata.Name)
		}
	}
	return m, signer, nil
}

// CheckCoreVersion refuses a core upgrade below the running version
// (`downgrade`). Equal versions pass: re-applying the running
// release is not a downgrade.
func CheckCoreVersion(bundleVersion, running string) error {
	c, err := semver.CompareStrings(bundleVersion, running)
	if err != nil {
		return invalidf("core version: %v", err)
	}
	if c < 0 {
		return ErrDowngrade
	}
	return nil
}

// ErrDowngrade is a core preset below the running version.
var ErrDowngrade = errors.New("bundle: downgrade")
