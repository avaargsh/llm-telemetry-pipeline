package ledger

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// CatalogUsageWindow binds a published tariff and its stored payload to
// independently aggregated event-time usage. Callers must recompute the
// canonical payload fingerprint before using the rates for estimation.
type CatalogUsageWindow struct {
	Publication PriceEffectivePeriodRecord
	Payload PriceTariffPayloadRecord
	Usage ModelWindowCapture
}

// CatalogUsageSnapshot captures the published schedule, registry bindings,
// payloads and authoritative usage in one scoped read-only transaction.
// It returns no partial results on missing coverage or inconsistent bindings.
func (s *ScopedUsageReader) CatalogUsageSnapshot(ctx context.Context, tenant, project string, from, to time.Time) ([]CatalogUsageWindow, error) {
	if !validLedgerPriceInstant(from) || !validLedgerPriceInstant(to) ||
		!from.Before(to) || to.Sub(from) > MaxUsageWindow {
		return nil, ErrInvalidPricePeriodWindow
	}
	return scopedRead(ctx, s, tenant, project, func(tx *sql.Tx) ([]CatalogUsageWindow, error) {
		for _, verify := range []func(context.Context, *sql.Tx) error{
			verifyPriceRegistryPrivileges, verifyPriceTariffPayloadPrivileges, verifyPriceEffectivePeriodPrivileges,
		} {
			if err := verify(ctx, tx); err != nil {
				return nil, err
			}
		}
		periods, err := queryCatalogPublications(ctx, tx, tenant, project, from, to)
		if err != nil {
			return nil, err
		}
		windows, err := catalogUsageWindows(from, to, periods)
		if err != nil {
			return nil, err
		}
		result := make([]CatalogUsageWindow, 0, len(periods))
		for i, period := range periods {
			if !validPriceVersionLookup(period.PriceVersion) {
				return nil, ErrInvalidPriceVersion
			}
			fingerprint, err := queryPriceVersionFingerprint(ctx, tx, tenant, project, period.PriceVersion)
			if err != nil {
				return nil, err
			}
			var payload PriceTariffPayloadRecord
			err = tx.QueryRowContext(ctx, `
SELECT price_version, price_fingerprint, payload_schema_version, currency, rates
FROM public.usage_query_price_tariffs
WHERE tenant_id=$1 AND project_id=$2 AND price_version=$3`,
				tenant, project, period.PriceVersion).Scan(&payload.Version, &payload.Fingerprint,
				&payload.SchemaVersion, &payload.Currency, &payload.RatesJSON)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, ErrPriceTariffPayloadNotFound
			}
			if err != nil {
				return nil, err
			}
			if payload.SchemaVersion != 1 {
				return nil, ErrPriceTariffPayloadNotFound
			}
			if payload.Version != period.PriceVersion || payload.Fingerprint != fingerprint || period.PriceFingerprint != fingerprint {
				return nil, ErrPriceVersionMismatch
			}
			result = append(result, CatalogUsageWindow{
				Publication: period, Payload: payload,
				Usage: ModelWindowCapture{ModelQueryWindow: windows[i]},
			})
		}
		captures, err := captureModelWindows(ctx, tx, tenant, project, windows)
		if err != nil {
			return nil, err
		}
		for i := range result {
			result[i].Usage = captures[i]
		}
		return result, nil
	})
}
