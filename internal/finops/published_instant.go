package finops

import (
	"errors"
	"regexp"
	"time"
)

var publishedInstantPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-5][0-9]:[0-5][0-9](\.[0-9]{1,9})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

// ParsePublishedInstant validates published catalog query timestamps before
// parsing can discard fractional digits. Return a nonzero UTC instant with
// a four-digit year and exact PostgreSQL microsecond precision.
func ParsePublishedInstant(raw string) (time.Time, error) {
	if len(raw) > 35 || !publishedInstantPattern.MatchString(raw) {
		return time.Time{}, errors.New("invalid published catalog instant")
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || t.Year() < 1 || t.Nanosecond()%1000 != 0 {
		return time.Time{}, errors.New("invalid published catalog instant")
	}
	t = t.UTC()
	if t.IsZero() || t.Year() < 1 || t.Year() > 9999 {
		return time.Time{}, errors.New("invalid published catalog instant")
	}
	return t, nil
}
