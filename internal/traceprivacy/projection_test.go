package traceprivacy

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

const sample = `{"resourceSpans":[{"resource":{"attributes":[{"key":"secret","value":{"stringValue":"secret-canary"}}]},"scopeSpans":[{"scope":{"name":"secret-canary"},"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"1111111111111111","parentSpanId":"2222222222222222","name":"secret-canary","traceState":"secret-canary","kind":1,"startTimeUnixNano":"100","endTimeUnixNano":"200","attributes":[{"key":"gen_ai.prompt","value":{"stringValue":"secret-canary"}}],"events":[{"name":"secret-canary"}],"links":[{"traceState":"secret-canary"}],"status":{"code":2,"message":"secret-canary"}}]}]}]}`

func TestProjectStructuralTrace(t *testing.T) {
	out, err := ProjectJSON([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"1111111111111111","parentSpanId":"2222222222222222","name":"trace.span","kind":1,"startTimeUnixNano":"100","endTimeUnixNano":"200","status":{"code":2}}]}]}]}`
	if string(out) != want || strings.Contains(string(out), "secret-canary") {
		t.Fatalf("unexpected projection: %s", out)
	}
	again, err := ProjectJSON(out)
	if err != nil || string(again) != string(out) {
		t.Fatal("projection is not idempotent")
	}
}

func TestProjectRejectsInvalidBatch(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"empty", `{"resourceSpans":[]}`},
		{"null", `null`},
		{"invalid-id", strings.Replace(sample, "1111111111111111", "secret-canary", 1)},
		{"zero-id", strings.Replace(sample, "1111111111111111", "0000000000000000", 1)},
		{"invalid-parent", strings.Replace(sample, "2222222222222222", "secret-canary", 1)},
		{"invalid-time", strings.Replace(sample, `"200"`, `"99"`, 1)},
		{"noncanonical-time", strings.Replace(sample, `"200"`, `"0200"`, 1)},
		{"invalid-kind", strings.Replace(sample, `"kind":1`, `"kind":6`, 1)},
		{"invalid-status", strings.Replace(sample, `"code":2`, `"code":3`, 1)},
		{"duplicate-key", strings.Replace(sample, `"kind":1`, `"kind":1,"kind":2`, 1)},
		{"case-alias", strings.Replace(sample, `"kind":1`, `"Kind":1`, 1)},
		{"null-kind", strings.Replace(sample, `"kind":1`, `"kind":null`, 1)},
		{"trailing", sample + `{}`},
		{"oversize", strings.Repeat(" ", MaxJSONBytes+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := ProjectJSON([]byte(tc.body))
			if err == nil || out != nil {
				t.Fatal("expected whole-batch rejection")
			}
			if strings.Contains(err.Error(), "secret-canary") {
				t.Fatal("raw input escaped")
			}
		})
	}
}

func TestProjectRejectsDuplicateSpanIdentityAndTooManySpans(t *testing.T) {
	var request map[string]any
	if err := json.Unmarshal([]byte(sample), &request); err != nil {
		t.Fatal(err)
	}
	scope := request["resourceSpans"].([]any)[0].(map[string]any)["scopeSpans"].([]any)[0].(map[string]any)
	span := scope["spans"].([]any)[0].(map[string]any)
	for _, n := range []int{2, MaxSpans, MaxSpans + 1} {
		spans := make([]any, n)
		for i := range spans {
			copySpan := make(map[string]any)
			for k, v := range span {
				copySpan[k] = v
			}
			if n != 2 {
				copySpan["spanId"] = fmt.Sprintf("%016x", i+1000)
			}
			spans[i] = copySpan
		}
		scope["spans"] = spans
		b, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		out, err := ProjectJSON(b)
		if n == MaxSpans {
			if err != nil || len(out) == 0 {
				t.Fatal("exact span limit must pass", err)
			}
		} else if err == nil || out != nil {
			t.Fatal("expected rejection")
		}
	}
}
