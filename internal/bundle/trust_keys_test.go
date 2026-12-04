package bundle

import "testing"

// Release builds inject their keys as one comma separated string.
func TestInjectedReleaseKeys(t *testing.T) {
	pub1, _, _ := GenerateKey()
	pub2, _, _ := GenerateKey()
	k2, _ := ParseTrustKey(pub2)
	defer func(old string) { trustedReleaseKeys = old }(trustedReleaseKeys)
	trustedReleaseKeys = ""
	if len(ReleaseKeys()) != 0 {
		t.Fatal("a build without injected keys trusts a release key")
	}
	trustedReleaseKeys = " " + pub1 + ",," + k2.String() + " "
	keys := ReleaseKeys()
	if len(keys) != 2 || keys[0] != pub1 || keys[1] != k2.String() {
		t.Fatalf("keys %q", keys)
	}
	trust, err := NewTrust(true)
	if err != nil || trust.Len() != 2 {
		t.Fatalf("trust of %d keys: %v", trust.Len(), err)
	}
	if _, err := NewTrust(false); err != nil {
		t.Fatal(err)
	}
}
