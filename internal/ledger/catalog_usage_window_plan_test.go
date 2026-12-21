package ledger

import (
	"errors"
	"testing"
	"time"
)

func TestCatalogUsageWindows(t *testing.T) {
	start := time.Date(2026, 11, 21, 0, 0, 0, 0, time.UTC)
	at := func(hour int) time.Time { return start.Add(time.Duration(hour) * time.Hour) }
	period := func(from, to int) PriceEffectivePeriodRecord {
		return PriceEffectivePeriodRecord{EffectiveFrom: at(from), EffectiveTo: at(to)}
	}
	for _, tc := range []struct {
		name string
		periods []PriceEffectivePeriodRecord
		want []ModelQueryWindow
	}{
		{"clipped adjacent", []PriceEffectivePeriodRecord{period(-1, 1), period(1, 3)}, []ModelQueryWindow{{From: at(0), To: at(1)}, {From: at(1), To: at(2)}}},
		{"one covering", []PriceEffectivePeriodRecord{period(-1, 3)}, []ModelQueryWindow{{From: at(0), To: at(2)}}},
		{"empty", nil, nil},
		{"leading gap", []PriceEffectivePeriodRecord{period(1, 2)}, nil},
		{"trailing gap", []PriceEffectivePeriodRecord{period(0, 1)}, nil},
		{"middle gap", []PriceEffectivePeriodRecord{period(-1, 0), period(1, 3)}, nil},
		{"overlap", []PriceEffectivePeriodRecord{period(0, 2), period(1, 3)}, nil},
		{"out of order", []PriceEffectivePeriodRecord{period(1, 2), period(0, 1)}, nil},
		{"empty period", []PriceEffectivePeriodRecord{period(0, 0), period(0, 2)}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := catalogUsageWindows(at(0), at(2), tc.periods)
			if tc.want == nil {
				if got != nil || !errors.Is(err, ErrCatalogCoverage) {
					t.Fatalf("expected rejected coverage: %+v %v", got, err)
				}
				return
			}
			if err != nil || len(got) != len(tc.want) {
				t.Fatalf("unexpected windows: %+v %v", got, err)
			}
			for i, w := range got {
				if !w.From.Equal(tc.want[i].From) || !w.To.Equal(tc.want[i].To) {
					t.Fatalf("window %d: %+v", i, w)
				}
			}
		})
	}
}
