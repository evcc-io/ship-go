package ship

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"strings"
)

// convert incoming EEBUS json format into standard json format
func JsonFromEEBUSJson(data []byte) []byte {
	// The PMCP device mistakenly adds an `0x00` byte at the end of many
	// messages. Trim it first so the remaining bytes are valid JSON.
	data = bytes.Trim(data, "\x00")

	// Compact JSON to remove extra whitespaces
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, data); err == nil {
		data = compacted.Bytes()
	}

	var result = bytes.ReplaceAll(data, []byte("[{"), []byte("{"))
	result = bytes.ReplaceAll(result, []byte("},{"), []byte(","))
	result = bytes.ReplaceAll(result, []byte("}]"), []byte("}"))
	result = bytes.ReplaceAll(result, []byte("[]"), []byte("{}"))
	return result
}

// convert objects in json to be arrays with each field being an array element as eebus expects it.
// Reads the tokens in order, so object fields keep the order EEBUS requires; scalars are copied verbatim.
func writeEEBUSJsonValue(dec *jsontext.Decoder, enc *jsontext.Encoder) error {
	switch dec.PeekKind() {
	case '{':
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		if err := enc.WriteToken(jsontext.BeginArray); err != nil {
			return err
		}
		for dec.PeekKind() != '}' {
			name, err := dec.ReadToken()
			if err != nil {
				return err
			}
			if err := enc.WriteToken(jsontext.BeginObject); err != nil {
				return err
			}
			if err := enc.WriteToken(name); err != nil {
				return err
			}
			if err := writeEEBUSJsonValue(dec, enc); err != nil {
				return err
			}
			if err := enc.WriteToken(jsontext.EndObject); err != nil {
				return err
			}
		}
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		return enc.WriteToken(jsontext.EndArray)

	case '[':
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		if err := enc.WriteToken(jsontext.BeginArray); err != nil {
			return err
		}
		for dec.PeekKind() != ']' {
			if err := writeEEBUSJsonValue(dec, enc); err != nil {
				return err
			}
		}
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		return enc.WriteToken(jsontext.EndArray)

	default:
		value, err := dec.ReadValue()
		if err != nil {
			return err
		}
		return enc.WriteValue(value)
	}
}

// convert json into the EEBUS json format
func JsonIntoEEBUSJson(data []byte) (string, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	if kind := dec.PeekKind(); kind != '{' {
		if _, err := dec.ReadToken(); err != nil {
			return "", err
		}
		return "", fmt.Errorf("expected a json object, got %v", kind)
	}

	var buf bytes.Buffer
	if err := writeEEBUSJsonValue(dec, jsontext.NewEncoder(&buf)); err != nil {
		return "", err
	}

	// the encoder ends a top-level value with a newline
	var json = strings.TrimSuffix(buf.String(), "\n")

	// we are lazy: fix the first item being put into an array
	json = strings.TrimPrefix(json, "[")
	json = strings.TrimSuffix(json, "]")

	return json, nil
}
