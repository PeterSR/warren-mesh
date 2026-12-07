package store

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
)

// Self is what Warren tells a program about the node behind its socket.
// State is "active", or "leaving" once the node has begun to leave: reads
// still answer then and every write is refused.
type Self struct {
	Mesh    string `json:"mesh"`
	Node    string `json:"node"`
	Program string `json:"program"`
	State   string `json:"state"`
}

// Self reads GET /v1/store/self. Any StoreAccess role may call it.
func (c *Client) Self(ctx context.Context) (Self, error) {
	var s Self
	err := c.do(ctx, http.MethodGet, "/v1/store/self", nil, &s)
	return s, err
}

// DeriveKey asks for 32 bytes derived from the node key for this program and
// purpose (POST /v1/store/keys/derive): 1 to 64 bytes of [a-z0-9.-] starting
// with a letter. The same node, mesh, program and purpose always give the
// same key. It needs a role with `keys: true`. The caller should zero the
// result when done.
func (c *Client) DeriveKey(ctx context.Context, purpose string) ([]byte, error) {
	var out struct {
		Key string `json:"key"`
	}
	if err := c.do(ctx, http.MethodPost, "/v1/store/keys/derive", map[string]string{"purpose": purpose}, &out); err != nil {
		return nil, err
	}
	key, err := base64.RawURLEncoding.DecodeString(out.Key)
	if err != nil || len(key) != 32 {
		return nil, errors.New("store: Warren answered a malformed key")
	}
	return key, nil
}
