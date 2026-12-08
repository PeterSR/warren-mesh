package bundle

import (
	"errors"
	"io"
	"os"

	"aead.dev/minisign"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// SignArchive signs the entire format 1 archive, including embedded files.
func SignArchive(path string, private []byte) ([]byte, error) {
	var key minisign.PrivateKey
	if err := key.UnmarshalText(private); err != nil {
		return nil, err
	}
	r, _, err := readArchive(path)
	if err != nil {
		return nil, err
	}
	return r.SignWithComments(key, "warren bundle archive", "warren bundle signature"), nil
}

// VerifyArchive verifies a detached signature and returns the SHA256 of the
// same bytes for the extractor's subsequent verification pass.
func VerifyArchive(path string, sig []byte, trust *Trust) (string, error) {
	var s minisign.Signature
	if err := s.UnmarshalText(sig); err != nil {
		return "", invalidf("archive signature: %v", err)
	}
	r, hash, err := readArchive(path)
	if err != nil {
		return "", err
	}
	if trust == nil {
		return "", invalidf("archive signature by no trusted key")
	}
	for _, key := range trust.keys {
		pub, err := minisignKey(key, s.KeyID)
		if err != nil {
			return "", err
		}
		if r.Verify(pub, sig) {
			return hash, nil
		}
	}
	return "", invalidf("archive signature by no trusted key")
}

func readArchive(path string) (*minisign.Reader, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	limited := &io.LimitedReader{R: f, N: MaxCompressed + 1}
	r := minisign.NewReader(limited)
	hash, err := fsutil.SHA256Reader(r)
	if err != nil {
		return nil, "", err
	}
	if limited.N == 0 {
		return nil, "", errors.New("archive exceeds size limit")
	}
	return r, hash, nil
}
