package client

import (
	"context"
	"net/url"
)

// Secret is one delivered Secret: its values by name. Data is plaintext;
// overwrite it (clear) when done with it.
type Secret struct {
	Name  string            `json:"name"`
	From  string            `json:"from"`
	Epoch string            `json:"epoch"`
	Data  map[string][]byte `json:"data"`
}

// SecretRef is one entry of the program's `secrets` without its values. A
// new Epoch means new values.
type SecretRef struct {
	Name  string `json:"name"`
	From  string `json:"from"`
	As    string `json:"as"`
	State string `json:"state"`
	Epoch string `json:"epoch,omitempty"`
}

// Secret reads one of the program's `as: api` secrets. A 503 `unavailable`
// Error means nothing is delivered to this node.
func (c *Client) Secret(ctx context.Context, name string) (Secret, error) {
	var s Secret
	return s, c.getJSON(ctx, "/v1/secrets/"+url.PathEscape(name), &s)
}

// Secrets lists the program's secret entries and the list's version. With
// a since version it holds until the list differs from it (or a minute
// passes): the `onChange: notify` indication.
func (c *Client) Secrets(ctx context.Context, since string) ([]SecretRef, string, error) {
	var out struct {
		Version string      `json:"version"`
		Secrets []SecretRef `json:"secrets"`
	}
	path := "/v1/secrets"
	if since != "" {
		path += "?watch=1&since=" + url.QueryEscape(since)
	}
	err := c.getJSON(ctx, path, &out)
	return out.Secrets, out.Version, err
}
