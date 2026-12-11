package ship

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strings"
)

// convert incoming EEBUS json format into standard json format
func JsonFromEEBUSJson(data []byte) []byte {
	// The PMCP device mistakenly adds an `0x00` byte at the end of many
	// messages. Trim it first so the remaining bytes are valid JSON.
	data = bytes.Trim(data, "\x00")

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var result bytes.Buffer
	if _, err := eebusValueToJson(dec, &result, 0); err != nil || dec.More() {
		// leave invalid json to the caller's unmarshal error
		return data
	}

	return result.Bytes()
}

// maxEEBUSJsonDepth bounds the recursion on peer input, well below encoding/json's own limit
const maxEEBUSJsonDepth = 1000

var errEEBUSJsonTooDeep = errors.New("eebus json nested too deeply")

// eebusValueToJson writes the next value from dec in standard json format and reports
// whether it was an object. Walking tokens keeps string values untouched.
func eebusValueToJson(dec *json.Decoder, out *bytes.Buffer, depth int) (bool, error) {
	if depth > maxEEBUSJsonDepth {
		return false, errEEBUSJsonTooDeep
	}

	tok, err := dec.Token()
	if err != nil {
		return false, err
	}

	switch tok {
	case json.Delim('{'):
		out.WriteByte('{')
		for i := 0; dec.More(); i++ {
			key, err := dec.Token()
			if err != nil {
				return false, err
			}
			if i > 0 {
				out.WriteByte(',')
			}
			b, _ := json.Marshal(key)
			out.Write(b)
			out.WriteByte(':')
			if _, err := eebusValueToJson(dec, out, depth+1); err != nil {
				return false, err
			}
		}
		_, err := dec.Token()
		out.WriteByte('}')
		return true, err

	case json.Delim('['):
		start := out.Len()
		out.WriteByte('[')
		var ends []int // end offset of each item in out
		allObjects := true
		for dec.More() {
			if len(ends) > 0 {
				out.WriteByte(',')
			}
			isObject, err := eebusValueToJson(dec, out, depth+1)
			if err != nil {
				return false, err
			}
			allObjects = allObjects && isObject
			ends = append(ends, out.Len())
		}
		if _, err := dec.Token(); err != nil {
			return false, err
		}

		if !allObjects {
			out.WriteByte(']')
			return false, nil
		}

		// an array of objects (or an empty array) is an EEBUS object: merge its members
		items := bytes.Clone(out.Bytes()[start:])
		out.Truncate(start)
		out.WriteByte('{')
		from, written := 1, false
		for _, end := range ends {
			item := items[from : end-start]
			from = end - start + 1
			if len(item) > 2 {
				if written {
					out.WriteByte(',')
				}
				out.Write(item[1 : len(item)-1])
				written = true
			}
		}
		out.WriteByte('}')
		return false, nil

	default:
		b, err := json.Marshal(tok)
		out.Write(b)
		return false, err
	}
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
