package traceprivacy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"
)

var ErrAdmissionDenied = errors.New("trace admission denied")
var storageIDPattern = regexp.MustCompile(`^s_[0-9a-f]{32}$`)

// AuthorizeRequest is a trusted in-process hook. It must authenticate the
// immediate peer and resolve current project storage identity; never read a
// caller-selected scope or consume the request body. This is not a JWT verifier.
type AuthorizeRequest func(*http.Request) (string, error)

// ProjectedSink receives only the resolved storage identity and rebuilt JSON.
// A nil return acknowledges the sink's own acceptance boundary, not durability.
type ProjectedSink func(context.Context, string, []byte) error

// NewJSONAdmission is private-only. Its owner must install an authenticated
// listener, a real AuthorizeRequest, transport deadlines and concurrency limits.
// No original request headers or body are passed to the sink.
func NewJSONAdmission(authorize AuthorizeRequest, sink ProjectedSink) (http.Handler, error) {
	if authorize == nil || sink == nil {
		return nil, errors.New("invalid trace admission configuration")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Type", "application/json")
		fail := func(status int) { w.WriteHeader(status); _, _ = io.WriteString(w, "{\"error\":\"rejected\"}\n") }
		if r.Method != http.MethodPost || r.RequestURI != "/v1/traces" {
			fail(http.StatusForbidden)
			return
		}
		media := r.Header.Values("Content-Type")
		if len(media) != 1 || media[0] != "application/json" || len(r.Header.Values("Content-Encoding")) != 0 {
			fail(http.StatusUnsupportedMediaType)
			return
		}
		scope, err := authorize(r)
		if errors.Is(err, ErrAdmissionDenied) {
			fail(http.StatusForbidden)
			return
		}
		if err != nil || !storageIDPattern.MatchString(scope) {
			fail(http.StatusServiceUnavailable)
			return
		}
		if r.ContentLength > MaxJSONBytes {
			fail(http.StatusRequestEntityTooLarge)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, MaxJSONBytes+1))
		if err != nil {
			fail(http.StatusBadRequest)
			return
		}
		if len(body) > MaxJSONBytes {
			fail(http.StatusRequestEntityTooLarge)
			return
		}
		projected, err := ProjectJSON(body)
		if err != nil {
			fail(http.StatusBadRequest)
			return
		}
		if r.Context().Err() != nil || sink(r.Context(), scope, projected) != nil {
			fail(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{}\n")
	}), nil
}
