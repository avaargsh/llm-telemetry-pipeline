package ledger

import (
	"errors"
	"time"
)

var ErrCatalogCoverage = errors.New("published tariff periods do not completely and uniquely cover the usage window")

// catalogUsageWindows clips sorted, intersecting published periods to the
// requested window. Gaps, overlaps and malformed records fail closed.
func catalogUsageWindows(from, to time.Time, periods []PriceEffectivePeriodRecord) ([]ModelQueryWindow, error) {
	if !validLedgerPriceInstant(from) || !validLedgerPriceInstant(to) ||
		!from.Before(to) || to.Sub(from) > MaxUsageWindow ||
		len(periods) == 0 || len(periods) > MaxModelQueryWindows {
		return nil, ErrCatalogCoverage
	}
	cursor := from.UTC()
	windows := make([]ModelQueryWindow, 0, len(periods))
	for _, period := range periods {
		start, end := period.EffectiveFrom.UTC(), period.EffectiveTo.UTC()
		if !validLedgerPriceInstant(start) || !validLedgerPriceInstant(end) ||
			!start.Before(end) || !start.Before(to) || !end.After(from) {
			return nil, ErrCatalogCoverage
		}
		if start.Before(from) {
			start = from.UTC()
		}
		if end.After(to) {
			end = to.UTC()
		}
		if !start.Equal(cursor) || !start.Before(end) {
			return nil, ErrCatalogCoverage
		}
		windows = append(windows, ModelQueryWindow{From: start, To: end})
		cursor = end
	}
	if !cursor.Equal(to) {
		return nil, ErrCatalogCoverage
	}
	return windows, nil
}
