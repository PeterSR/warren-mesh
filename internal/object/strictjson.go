package object

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

const maxJSONDepth = 32

// checkJSON verifies that b is exactly one well-formed JSON value in valid
// UTF-8, with no duplicate object keys at any depth and bounded nesting.
func checkJSON(b []byte) error {
	if !utf8.Valid(b) {
		return invalidf("not valid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := checkValue(dec, 0); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return invalidf("trailing data after JSON value")
	}
	return nil
}

func checkValue(dec *json.Decoder, depth int) error {
	if depth > maxJSONDepth {
		return invalidf("JSON nested deeper than %d", maxJSONDepth)
	}
	tok, err := dec.Token()
	if err != nil {
		return invalidf("malformed JSON: %v", err)
	}
	d, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch d {
	case '{':
		seen := map[string]bool{}
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return invalidf("malformed JSON: %v", err)
			}
			k, _ := kt.(string)
			if seen[k] {
				return invalidf("duplicate JSON key %q", k)
			}
			seen[k] = true
			if err := checkValue(dec, depth+1); err != nil {
				return err
			}
		}
	case '[':
		for dec.More() {
			if err := checkValue(dec, depth+1); err != nil {
				return err
			}
		}
	}
	if _, err := dec.Token(); err != nil { // the closing delimiter
		return invalidf("malformed JSON: %v", err)
	}
	return nil
}

// decodeLenient unmarshals b into v ignoring unknown fields.
func decodeLenient(b []byte, v any) error {
	return json.Unmarshal(b, v)
}
