package finops

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/event"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestPriceEffectivePeriodsRealLogin(t *testing.T) {
	admin := tariffCatalogAdminDB(t)
	cliBin := buildPublishedCatalogCLI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	suffix := strings.ToLower(rand.Text())
	role := "m139c_reader_" + suffix
	tenant, project := "m139c-"+suffix, "project-a"
	password := rand.Text()
	ident := pgx.Identifier{role}.Sanitize()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := admin.ExecContext(ctx, "CREATE ROLE "+ident+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+password+"'"); err != nil {
		t.Fatal("create disposable login")
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if _, err := admin.ExecContext(c, "DELETE FROM public.usage_query_scope_bindings WHERE login_role=$1", role); err != nil {
			t.Errorf("remove test scope: %v", err)
		}
		if _, err := admin.ExecContext(c, "REVOKE llm_telemetry_usage_query_reader FROM "+ident); err != nil {
			t.Errorf("revoke test role: %v", err)
		}
		if _, err := admin.ExecContext(c, "DROP ROLE "+ident); err != nil {
			t.Errorf("drop test role: %v", err)
		}
	})
	exec("GRANT llm_telemetry_usage_query_reader TO " + ident)
	exec("INSERT INTO public.usage_query_scope_bindings(login_role,tenant_id,project_id) VALUES ($1,$2,$3)", role, tenant, project)

	register := func(projectID, version string) {
		t.Helper()
		table := PriceTable{
			Version: version, Currency: "USD",
			Rates: []ModelRate{{Model: "model-a", InputPerMillion: "1", OutputPerMillion: "2"}},
		}
		if version == "v2" {
			table.Rates[0].InputPerMillion = "3"
			table.Rates[0].OutputPerMillion = "4"
		}
		payload, err := CanonicalTariffPayload(table)
		if err != nil {
			t.Fatal(err)
		}
		exec("INSERT INTO public.price_version_registry(tenant_id,project_id,price_version,price_fingerprint) VALUES ($1,$2,$3,$4)",
			tenant, projectID, version, payload.Fingerprint)
		if _, err := RegisterTariffPayload(ctx, admin, tenant, projectID, table); err != nil {
			t.Fatalf("register payload %s/%s: %v", projectID, version, err)
		}
	}
	register(project, "v1")
	register(project, "v2")
	register(project, "v3")
	register("project-b", "other-v1")

	start := time.Date(2026, 11, 21, 0, 0, 0, 0, time.UTC)
	mid := start.Add(time.Hour)
	end := mid.Add(time.Hour)
	first, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: project, PriceVersion: "v1",
		EffectiveFrom: start, EffectiveTo: mid,
		Reason: "initial tariff", SourceReference: "change-001",
	})
	if err != nil || first.PriceFingerprint == "" || first.PublishedAt.IsZero() || first.PublishedBy == "" {
		t.Fatalf("publish first period: %+v %v", first, err)
	}
	second, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: project, PriceVersion: "v2",
		EffectiveFrom: mid, EffectiveTo: end, Reason: "scheduled price change",
	})
	if err != nil || second.PriceVersion != "v2" {
		t.Fatalf("publish adjacent period: %+v %v", second, err)
	}
	if _, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: project, PriceVersion: "v3",
		EffectiveFrom: mid.Add(-time.Minute), EffectiveTo: end.Add(time.Minute), Reason: "overlap",
	}); !errors.Is(err, ErrPricePeriodOverlap) {
		t.Fatalf("overlapping period: %v", err)
	}
	if _, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: "project-b", PriceVersion: "other-v1",
		EffectiveFrom: start, EffectiveTo: mid, Reason: "separate project",
	}); err != nil {
		t.Fatalf("different project overlap should be allowed: %v", err)
	}
	if _, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: project, PriceVersion: "missing",
		EffectiveFrom: end, EffectiveTo: end.Add(time.Hour), Reason: "missing payload",
	}); !errors.Is(err, ledger.ErrPriceTariffPayloadNotFound) {
		t.Fatalf("missing payload: %v", err)
	}
	if _, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: project, PriceVersion: "v3",
		EffectiveFrom: end.Add(time.Nanosecond), EffectiveTo: end.Add(time.Hour), Reason: "unaligned",
	}); !errors.Is(err, ErrInvalidPricePeriod) {
		t.Fatalf("submicrosecond boundary: %v", err)
	}
	if _, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
		TenantID: tenant, ProjectID: project, PriceVersion: "v3",
		EffectiveFrom: end, EffectiveTo: end.Add(time.Hour), Reason: "  ",
	}); !errors.Is(err, ErrInvalidPricePeriod) {
		t.Fatalf("empty reason: %v", err)
	}
	var v3Fingerprint string
	if err := admin.QueryRowContext(ctx,
		"SELECT price_fingerprint FROM public.price_tariff_payloads WHERE tenant_id=$1 AND project_id=$2 AND price_version='v3'",
		tenant, project).Scan(&v3Fingerprint); err != nil {
		t.Fatal(err)
	}
	repeatableRead, err := admin.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	_, err = repeatableRead.ExecContext(ctx, `
INSERT INTO public.price_tariff_effective_periods
    (tenant_id,project_id,price_version,price_fingerprint,effective_from,effective_to,publication_reason)
VALUES ($1,$2,'v3',$3,$4,$5,'wrong isolation')`,
		tenant, project, v3Fingerprint, end.Add(time.Hour), end.Add(2*time.Hour))
	if err == nil || !strings.Contains(err.Error(), "requires READ COMMITTED") {
		_ = repeatableRead.Rollback()
		t.Fatalf("database accepted unsafe publication isolation: %v", err)
	}
	_ = repeatableRead.Rollback()

	// The per-project lock row must survive ordinary mutation attempts.
	raceStart, raceEnd := end.Add(2*time.Hour), end.Add(3*time.Hour)
	startGate := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, version := range []string{"v1", "v2"} {
		wg.Add(1)
		go func(v string) {
			defer wg.Done()
			<-startGate
			_, err := PublishTariffPeriod(ctx, admin, PricePeriodPublication{
				TenantID: tenant, ProjectID: project, PriceVersion: v,
				EffectiveFrom: raceStart, EffectiveTo: raceEnd, Reason: "concurrent publication",
			})
			results <- err
		}(version)
	}
	close(startGate)
	wg.Wait()
	close(results)
	successes, overlaps := 0, 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrPricePeriodOverlap):
			overlaps++
		default:
			t.Fatalf("unexpected concurrent publication error: %v", err)
		}
	}
	if successes != 1 || overlaps != 1 {
		t.Fatalf("concurrent exclusion results: success=%d overlap=%d", successes, overlaps)
	}

	cfg, err := pgx.ParseConfig(os.Getenv("TEST_POSTGRES_DSN"))
	if err != nil {
		t.Fatal("parse fixture DSN")
	}
	cfg.User, cfg.Password = role, password
	readerDB := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = readerDB.Close() })
	reader, err := ledger.NewScopedUsageReader(ctx, readerDB, tenant, project)
	if err != nil {
		t.Fatal(err)
	}
	periods, err := reader.PriceEffectivePeriods(ctx, tenant, project, start, end.Add(time.Hour))
	if err != nil || len(periods) != 2 || periods[0].PriceVersion != "v1" || periods[1].PriceVersion != "v2" {
		t.Fatalf("read scoped periods: %+v %v", periods, err)
	}
	if periods[0].PublishedBy == "" || periods[0].Reason != "initial tariff" || periods[0].SourceReference != "change-001" {
		t.Fatalf("publication evidence missing: %+v", periods[0])
	}
	// A boundary event belongs to the second half-open publication only.
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		for _, q := range []string{
			"DELETE FROM public.event_outbox WHERE event_id IN (SELECT event_id FROM public.usage_ledger WHERE tenant_id=$1)",
			"DELETE FROM public.usage_ledger WHERE tenant_id=$1",
		} {
			if _, err := admin.ExecContext(c, q, tenant); err != nil {
				t.Errorf("catalog usage fixture cleanup: %v", err)
			}
		}
	})
	e, err := event.SyntheticUsageEvent(tenant, 0, mid)
	if err != nil {
		t.Fatal(err)
	}
	e.TenantID, e.ProjectID, e.Timestamp = tenant, project, mid
	e.Model, e.PromptTokens, e.CompletionTokens = "model-a", 10, 3
	if err := e.Seal(); err != nil {
		t.Fatal(err)
	}
	if result, err := (&ledger.Store{DB: admin}).Record(ctx, e); err != nil || result != ledger.Created {
		t.Fatalf("record usage: %v %v", result, err)
	}
	snapshot, err := reader.CatalogUsageSnapshot(ctx, tenant, project, start, end)
	if err != nil || len(snapshot) != 2 {
		t.Fatalf("catalog snapshot: %+v %v", snapshot, err)
	}
	if snapshot[0].Publication.PublicationID != first.PublicationID ||
		snapshot[1].Publication.PublicationID != second.PublicationID ||
		snapshot[0].Usage.Models == nil || len(snapshot[0].Usage.Models) != 0 ||
		len(snapshot[1].Usage.Models) != 1 || snapshot[1].Usage.Models[0].PromptTokens != "10" ||
		snapshot[1].Payload.Fingerprint != second.PriceFingerprint ||
		snapshot[1].Payload.Version != "v2" || len(snapshot[1].Payload.RatesJSON) == 0 {
		t.Fatalf("unexpected catalog usage: %+v", snapshot)
	}
	// Verify the cost consumer with real published prices and scoped usage.
	// The exact-boundary event belongs exclusively to v2 (3/4 USD per million).
	cost, err := EstimatePublishedCatalog(ctx, reader, tenant, project, start, end)
	if err != nil || len(cost.Windows) != 2 || cost.Currency != "USD" ||
		!cost.From.Equal(start) || !cost.To.Equal(end) || cost.TotalCost != "0.000042000000" {
		t.Fatalf("published catalog cost: %+v %v", cost, err)
	}
	if cost.Windows[0].PublicationID != first.PublicationID ||
		cost.Windows[0].Estimate.PriceVersion != "v1" ||
		cost.Windows[0].Estimate.PriceFingerprint != first.PriceFingerprint ||
		cost.Windows[0].Estimate.TotalCost != "0.000000000000" ||
		cost.Windows[0].Estimate.Models == nil || len(cost.Windows[0].Estimate.Models) != 0 ||
		!cost.Windows[0].From.Equal(start) || !cost.Windows[0].To.Equal(mid) ||
		cost.Windows[1].PublicationID != second.PublicationID ||
		cost.Windows[1].Estimate.PriceVersion != "v2" ||
		cost.Windows[1].Estimate.PriceFingerprint != second.PriceFingerprint ||
		cost.Windows[1].Estimate.TotalCost != "0.000042000000" ||
		!cost.Windows[1].From.Equal(mid) || !cost.Windows[1].To.Equal(end) {
		t.Fatal("published cost lost exact period or tariff evidence")
	}
	modelCosts := cost.Windows[1].Estimate.Models
	if len(modelCosts) != 1 || modelCosts[0].Model != "model-a" ||
		modelCosts[0].InputCost != "0.000030000000" || modelCosts[0].OutputCost != "0.000012000000" ||
		modelCosts[0].TotalCost != "0.000042000000" {
		t.Fatal("incorrect boundary event cost")
	}
	checkPublishedCatalogCLI(t, cliBin, role, password, tenant, project, start, end, &cost, "")
	checkPublishedCatalogCLI(t, cliBin, role, password, tenant, project, start, end.Add(time.Hour), nil, ledger.ErrCatalogCoverage.Error())
	checkPublishedCatalogCLI(t, cliBin, role, password, tenant, "project-b", start, mid, nil, "query database scope readiness failed")
	if got, err := EstimatePublishedCatalog(ctx, reader, tenant, project, start, end.Add(time.Hour)); !errors.Is(err, ledger.ErrCatalogCoverage) || got.Windows != nil || got.TotalCost != "" {
		t.Fatal("published cost accepted incomplete coverage")
	}
	if got, err := EstimatePublishedCatalog(ctx, reader, tenant, "project-b", start, mid); !errors.Is(err, ledger.ErrUsageQueryScope) || got.Windows != nil || got.TotalCost != "" {
		t.Fatal("published cost accepted a different project")
	}
	if got, err := reader.CatalogUsageSnapshot(ctx, tenant, project, start, end.Add(time.Hour)); got != nil || !errors.Is(err, ledger.ErrCatalogCoverage) {
		t.Fatalf("gap must reject complete snapshot: %+v %v", got, err)
	}
	if got, err := reader.CatalogUsageSnapshot(ctx, tenant, "project-b", start, mid); got != nil || !errors.Is(err, ledger.ErrUsageQueryScope) {
		t.Fatalf("wrong scope: %+v %v", got, err)
	}
	var directCount int
	if err := readerDB.QueryRowContext(ctx, "SELECT count(*) FROM public.price_tariff_effective_periods").Scan(&directCount); err == nil {
		t.Fatal("runtime login unexpectedly read base period table")
	}
	var crossScopeRows int
	if err := readerDB.QueryRowContext(ctx,
		"SELECT count(*) FROM public.usage_query_price_periods WHERE tenant_id=$1 AND project_id=$2",
		tenant, "project-b").Scan(&crossScopeRows); err != nil || crossScopeRows != 0 {
		t.Fatalf("scoped view leaked another project: rows=%d err=%v", crossScopeRows, err)
	}
	for name, q := range map[string]string{
		"update": "UPDATE public.price_tariff_effective_periods SET publication_reason='rewritten'",
		"delete": "DELETE FROM public.price_tariff_effective_periods",
		"truncate": "TRUNCATE public.price_tariff_effective_periods",
	} {
		if _, err := admin.ExecContext(ctx, q); err == nil || !strings.Contains(err.Error(), "price tariff effective periods are append-only") {
			t.Fatalf("%s did not hit append-only trigger: %v", name, err)
		}
	}
	for name, q := range map[string]string{
		"scope lock update": "UPDATE public.price_tariff_period_scope_locks SET project_id='rewritten'",
		"scope lock delete": "DELETE FROM public.price_tariff_period_scope_locks",
		"scope lock truncate": "TRUNCATE public.price_tariff_period_scope_locks",
	} {
		if _, err := admin.ExecContext(ctx, q); err == nil || !strings.Contains(err.Error(), "price tariff period scope locks are append-only") {
			t.Fatalf("%s did not hit append-only trigger: %v", name, err)
		}
	}
	if _, err := admin.ExecContext(ctx, "DELETE FROM public.usage_query_scope_bindings WHERE login_role=$1", role); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.PriceEffectivePeriods(ctx, tenant, project, start, end); !errors.Is(err, ledger.ErrUsageQueryScope) {
		t.Fatalf("revoked scope read: %v", err)
	}
	if got, err := reader.CatalogUsageSnapshot(ctx, tenant, project, start, end); got != nil || !errors.Is(err, ledger.ErrUsageQueryScope) {
		t.Fatalf("revoked snapshot: %+v %v", got, err)
	}
	if got, err := EstimatePublishedCatalog(ctx, reader, tenant, project, start, end); !errors.Is(err, ledger.ErrUsageQueryScope) || got.Windows != nil || got.TotalCost != "" {
		t.Fatal("published cost accepted revoked scope")
	}
	checkPublishedCatalogCLI(t, cliBin, role, password, tenant, project, start, end, nil, "query database scope readiness failed")
	if cliBin != "" {
		t.Log("PASS real published catalog CLI: exact JSON, coverage gap, scope and revocation")
	}
	t.Log("PASS real PostgreSQL published catalog cost: exact boundary, distinct tariffs, scope and revocation")
}
