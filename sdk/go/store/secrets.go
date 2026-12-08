package store

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/url"
)

// PutSecret creates or replaces this program's Secret name
// (PUT /v1/store/secrets/<name>): up to 16 values of at most 64 KiB in all,
// sealed to this node alone under a new epoch. Warren names the Secret
// x-<program>-<name> and answers that name and the epoch. It needs a role
// with `secrets: true`; a Secret of that name that an operator made is
// refused (403). The caller should zero values when done.
func (c *Client) PutSecret(ctx context.Context, name string, values map[string][]byte) (secret, epoch string, err error) {
	enc := make(map[string]string, len(values))
	for n, v := range values {
		enc[n] = base64.RawURLEncoding.EncodeToString(v)
	}
	var out struct{ Name, Epoch string }
	if err := c.do(ctx, http.MethodPut, "/v1/store/secrets/"+url.PathEscape(name), map[string]any{"values": enc}, &out); err != nil {
		return "", "", err
	}
	return out.Name, out.Epoch, nil
}

// GetSecret reads the values of this program's Secret name and its epoch
// (GET /v1/store/secrets/<name>). A Secret that does not exist, or that is
// not this program's, is the code no-target. The caller should zero the
// values when done.
func (c *Client) GetSecret(ctx context.Context, name string) (values map[string][]byte, epoch string, err error) {
	var out struct {
		Epoch  string            `json:"epoch"`
		Values map[string]string `json:"values"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/store/secrets/"+url.PathEscape(name), nil, &out); err != nil {
		return nil, "", err
	}
	values = make(map[string][]byte, len(out.Values))
	for n, e := range out.Values {
		raw, err := base64.RawURLEncoding.DecodeString(e)
		if err != nil {
			return nil, "", errors.New("store: Warren answered a malformed value")
		}
		values[n] = raw
	}
	return values, out.Epoch, nil
}

// DeleteSecret deletes this program's Secret name
// (DELETE /v1/store/secrets/<name>).
func (c *Client) DeleteSecret(ctx context.Context, name string) (Change, error) {
	var out Change
	err := c.do(ctx, http.MethodDelete, "/v1/store/secrets/"+url.PathEscape(name), nil, &out)
	return out, err
}
