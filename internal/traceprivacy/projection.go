// Package traceprivacy defines a deliberately minimal, non-authoritative trace
// projection. It is not an OTLP receiver, authenticator or persistence boundary.
package traceprivacy

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const MaxJSONBytes = 256 * 1024
const MaxSpans = 256
const maxDepth = 64

var ErrInvalid = errors.New("invalid structural trace batch")

// ProjectJSON accepts a bounded OTLP/JSON subset with canonical hexadecimal IDs,
// decimal-string timestamps and numeric enum values. It rebuilds the entire
// output rather than mutating input, drops all free text and attributes, and
// rejects malformed batches atomically. It must run before any storage/export.
// Scope comes from a separate authenticated transport, never from this body.
// IDs and timing remain caller-controlled; this is not covert-channel prevention.
func ProjectJSON(body []byte) ([]byte, error) {
	if len(body) == 0 || len(body) > MaxJSONBytes || !utf8.Valid(body) {
		return nil, ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if !uniqueValue(d, 0) {
		return nil, ErrInvalid
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, ErrInvalid
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(body, &root) != nil || !exactKeys(root, "resourceSpans") {
		return nil, ErrInvalid
	}
	resources, ok := objects(root["resourceSpans"])
	if !ok {
		return nil, ErrInvalid
	}
	spans := make([]projectedSpan, 0)
	seen := map[string]bool{}
	for _, resource := range resources {
		if !exactKeys(resource, "scopeSpans") {
			return nil, ErrInvalid
		}
		scopes, ok := objects(resource["scopeSpans"])
		if !ok {
			return nil, ErrInvalid
		}
		for _, scope := range scopes {
			if !exactKeys(scope, "spans") {
				return nil, ErrInvalid
			}
			items, ok := objects(scope["spans"])
			if !ok {
				return nil, ErrInvalid
			}
			for _, item := range items {
				if len(spans) >= MaxSpans {
					return nil, ErrInvalid
				}
				s, ok := projectSpan(item)
				key := s.TraceID + s.SpanID
				if !ok || seen[key] {
					return nil, ErrInvalid
				}
				seen[key] = true
				spans = append(spans, s)
			}
		}
	}
	if len(spans) == 0 {
		return nil, ErrInvalid
	}
	type scope struct {
		Spans []projectedSpan `json:"spans"`
	}
	type resource struct {
		Scopes []scope `json:"scopeSpans"`
	}
	out := struct {
		Resources []resource `json:"resourceSpans"`
	}{[]resource{{[]scope{{spans}}}}}
	b, err := json.Marshal(out)
	if err != nil || len(b) > MaxJSONBytes {
		return nil, ErrInvalid
	}
	return b, nil
}

type projectedSpan struct {
	TraceID  string `json:"traceId"`
	SpanID   string `json:"spanId"`
	ParentID string `json:"parentSpanId,omitempty"`
	Name     string `json:"name"`
	Kind     int    `json:"kind"`
	Start    string `json:"startTimeUnixNano"`
	End      string `json:"endTimeUnixNano"`
	Status   struct {
		Code int `json:"code"`
	} `json:"status"`
}

func projectSpan(m map[string]json.RawMessage) (projectedSpan, bool) {
	var s projectedSpan
	if !exactKeys(m, "traceId", "spanId", "parentSpanId", "kind", "startTimeUnixNano", "endTimeUnixNano", "status") {
		return s, false
	}
	var ok bool
	s.TraceID, ok = stringValue(m["traceId"])
	if !ok || !validID(s.TraceID, 16) {
		return s, false
	}
	s.SpanID, ok = stringValue(m["spanId"])
	if !ok || !validID(s.SpanID, 8) {
		return s, false
	}
	if raw, exists := m["parentSpanId"]; exists {
		s.ParentID, ok = stringValue(raw)
		if !ok || (s.ParentID != "" && (!validID(s.ParentID, 8) || s.ParentID == s.SpanID)) {
			return s, false
		}
	}
	s.Start, ok = stringValue(m["startTimeUnixNano"])
	if !ok {
		return s, false
	}
	start, ok := timestamp(s.Start)
	if !ok {
		return s, false
	}
	s.End, ok = stringValue(m["endTimeUnixNano"])
	if !ok {
		return s, false
	}
	end, ok := timestamp(s.End)
	if !ok || end < start {
		return s, false
	}
	s.Kind, ok = enum(m["kind"], 5)
	if !ok {
		return s, false
	}
	if raw, exists := m["status"]; exists {
		var status map[string]json.RawMessage
		if json.Unmarshal(raw, &status) != nil || status == nil || !exactKeys(status, "code") {
			return s, false
		}
		s.Status.Code, ok = enum(status["code"], 2)
		if !ok {
			return s, false
		}
	}
	s.Name = "trace.span"
	return s, true
}
func objects(raw json.RawMessage) ([]map[string]json.RawMessage, bool) {
	var a []map[string]json.RawMessage
	if json.Unmarshal(raw, &a) != nil || a == nil {
		return nil, false
	}
	for _, m := range a {
		if m == nil {
			return nil, false
		}
	}
	return a, true
}
func exactKeys(m map[string]json.RawMessage, keys ...string) bool {
	if m == nil {
		return false
	}
	for k := range m {
		for _, canonical := range keys {
			if k != canonical && strings.EqualFold(k, canonical) {
				return false
			}
		}
	}
	return true
}
func stringValue(raw json.RawMessage) (string, bool) {
	var s string
	returnString := len(raw) > 0 && raw[0] == '"' && json.Unmarshal(raw, &s) == nil
	return s, returnString
}
func validID(s string, n int) bool {
	if len(s) != 2*n || s != strings.ToLower(s) || s == strings.Repeat("0", 2*n) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
func timestamp(s string) (uint64, bool) {
	v, err := strconv.ParseUint(s, 10, 64)
	return v, err == nil && v > 0 && strconv.FormatUint(v, 10) == s
}
func enum(raw json.RawMessage, max int) (int, bool) {
	if len(raw) == 0 {
		return 0, true
	}
	v, err := strconv.Atoi(string(raw))
	return v, err == nil && v >= 0 && v <= max && strconv.Itoa(v) == string(raw)
}

// Validate duplicate object keys everywhere, including ignored fields, with a
// bounded nesting depth. The decoder also enforces complete JSON syntax.
func uniqueValue(d *json.Decoder, depth int) bool {
	if depth > maxDepth {
		return false
	}
	t, err := d.Token()
	if err != nil {
		return false
	}
	delim, ok := t.(json.Delim)
	if !ok {
		return true
	}
	switch delim {
	case '{':
		seen := map[string]bool{}
		for d.More() {
			key, err := d.Token()
			s, ok := key.(string)
			if err != nil || !ok || seen[s] {
				return false
			}
			seen[s] = true
			if !uniqueValue(d, depth+1) {
				return false
			}
		}
		end, err := d.Token()
		return err == nil && end == json.Delim('}')
	case '[':
		for d.More() {
			if !uniqueValue(d, depth+1) {
				return false
			}
		}
		end, err := d.Token()
		return err == nil && end == json.Delim(']')
	default:
		return false
	}
}
