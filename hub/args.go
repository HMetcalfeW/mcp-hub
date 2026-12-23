package hub

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// canonicalArgs encodes a JSON object anew, so that the policy and the server
// read the same one: a name given twice keeps its last value only. Numbers keep
// their digits. Nothing and null are {}.
func canonicalArgs(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return json.RawMessage("{}"), nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var object map[string]any
	if err := dec.Decode(&object); err != nil {
		return nil, errors.New("the arguments are not a JSON object")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("there is more after the arguments object")
	}
	out, err := json.Marshal(object)
	if err != nil {
		return nil, fmt.Errorf("encode the arguments: %w", err)
	}
	return out, nil
}
