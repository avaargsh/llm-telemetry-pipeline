package traceprivacy

import (
	"bytes"
	"encoding/json"
	"testing"
)

// Verify the output schema independently and check rejection and idempotence.
func FuzzProjectJSON(f *testing.F) {
	for _, seed := range [][]byte{
		[]byte(sample),
		[]byte(`{"resourceSpans":[]}`),
		[]byte(`{"resourceSpans":[],"resource\u0053pans":[]}`),
		[]byte(`{"resourceSpans":null}`),
		{0xff, 0xfe},
		bytes.Repeat([]byte("["), 65),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input []byte) {
		out, err := ProjectJSON(input)
		if err != nil {
			if out != nil || err != ErrInvalid {
				t.Fatal("rejected input returned data or unexpected diagnostic")
			}
			return
		}
		if len(input) > MaxJSONBytes || len(out) == 0 || len(out) > MaxJSONBytes {
			t.Fatal("accepted batch exceeded bounded envelope")
		}
		var result struct {
			Resources []struct {
				Scopes []struct {
					Spans []struct {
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
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		d := json.NewDecoder(bytes.NewReader(out))
		d.DisallowUnknownFields()
		if err := d.Decode(&result); err != nil || len(result.Resources) != 1 || len(result.Resources[0].Scopes) != 1 {
			t.Fatal("output escaped structural schema")
		}
		spans := result.Resources[0].Scopes[0].Spans
		if len(spans) == 0 || len(spans) > MaxSpans {
			t.Fatal("invalid projected span count")
		}
		for _, span := range spans {
			if span.Name != "trace.span" {
				t.Fatal("output retained caller-controlled span name")
			}
		}
		canonical, err := json.Marshal(result)
		if err != nil || !bytes.Equal(canonical, out) {
			t.Fatal("output is not exactly the independent structural schema")
		}
		again, err := ProjectJSON(out)
		if err != nil || !bytes.Equal(again, out) {
			t.Fatal("projection is not idempotent")
		}
	})
}
