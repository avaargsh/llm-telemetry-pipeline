package finops

import (
	"testing"
	"time"
)

func TestParsePublishedInstant(t *testing.T) {
	for _, tc := range []struct {
		name, input, want string
	}{
		{"utc", "2026-11-21T00:00:00Z", "2026-11-21T00:00:00Z"},
		{"microseconds", "2026-11-21T00:00:00.123456Z", "2026-11-21T00:00:00.123456Z"},
		{"zero-tail", "2026-11-21T00:00:00.123456000Z", "2026-11-21T00:00:00.123456Z"},
		{"offset", "2026-11-21T08:00:00+08:00", "2026-11-21T00:00:00Z"},
		{"negative-offset", "2026-11-20T17:00:00-07:00", "2026-11-21T00:00:00Z"},
		{"utc-year-underflow", "0001-01-01T00:30:00+01:00", ""},
		{"utc-year-overflow", "9999-12-31T23:30:00-01:00", ""},
		{"local-year-zero", "0000-12-31T23:30:00-01:00", ""},
		{"zero", "0001-01-01T00:00:00Z", ""},
		{"offset-zero", "0001-01-01T01:00:00+01:00", ""},
		{"submicrosecond", "2026-11-21T00:00:00.000000001Z", ""},
		{"truncated-digit", "2026-11-21T00:00:00.0000000001Z", ""},
		{"excess-zero-digits", "2026-11-21T00:00:00.0000000000Z", ""},
		{"comma", "2026-11-21T00:00:00,1Z", ""},
		{"invalid-offset-hour", "2026-11-21T00:00:00+24:00", ""},
		{"invalid-offset-minute", "2026-11-21T00:00:00+00:60", ""},
		{"single-digit-hour", "2026-11-21T0:00:00Z", ""},
		{"invalid-date", "2026-02-30T00:00:00Z", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParsePublishedInstant(tc.input)
			if tc.want == "" {
				if err == nil || !got.IsZero() {
					t.Fatalf("accepted invalid instant: %v", got)
				}
				return
			}
			if err != nil || got.Location() != time.UTC || got.Format(time.RFC3339Nano) != tc.want {
				t.Fatalf("instant=%v err=%v want=%s", got, err, tc.want)
			}
		})
	}
}
