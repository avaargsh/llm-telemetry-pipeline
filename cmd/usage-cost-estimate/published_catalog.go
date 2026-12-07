package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/finops"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

type publishedCatalogOutput struct {
	TenantID string `json:"tenant_id"`
	ProjectID string `json:"project_id"`
	PriceSource string `json:"price_source"`
	finops.PublishedCatalogEstimate
}

func runPublishedCatalog(fromText, toText string, out io.Writer) error {
	if fromText == "" || toText == "" {
		return errors.New("published catalog mode requires --from and --to")
	}
	from, fromErr := time.Parse(time.RFC3339Nano, fromText)
	to, toErr := time.Parse(time.RFC3339Nano, toText)
	if fromErr != nil || toErr != nil || from.IsZero() || to.IsZero() ||
		from.Year() < 1 || from.Year() > 9999 || to.Year() < 1 || to.Year() > 9999 ||
		from.Nanosecond()%1000 != 0 || to.Nanosecond()%1000 != 0 ||
		!from.Before(to) || to.Sub(from) > ledger.MaxUsageWindow {
		return errors.New("invalid published catalog time window")
	}
	dsn := os.Getenv("USAGE_QUERY_DATABASE_URL")
	if dsn == "" { return errors.New("USAGE_QUERY_DATABASE_URL is required") }
	tenant, project := os.Getenv("USAGE_QUERY_TENANT_ID"), os.Getenv("USAGE_QUERY_PROJECT_ID")
	if strings.TrimSpace(tenant) == "" || strings.TrimSpace(project) == "" {
		return errors.New("USAGE_QUERY_TENANT_ID and USAGE_QUERY_PROJECT_ID are required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil { return errors.New("open query database failed") }
	defer db.Close()
	db.SetMaxOpenConns(1)
	reader, err := ledger.NewScopedUsageReader(ctx, db, tenant, project)
	if err != nil { return errors.New("query database scope readiness failed") }
	result, err := finops.EstimatePublishedCatalog(ctx, reader, tenant, project, from, to)
	if err != nil {
		for _, known := range []error{ledger.ErrCatalogCoverage, ledger.ErrPriceVersionMismatch, ledger.ErrPriceTariffPayloadNotFound, ledger.ErrUsageQueryScope, finops.ErrMissingRate, finops.ErrInvalidEstimate, finops.ErrUsageWindowMismatch} {
			if errors.Is(err, known) { return known }
		}
		return errors.New("published catalog ledger query failed")
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(publishedCatalogOutput{TenantID:tenant, ProjectID:project, PriceSource:"published_catalog", PublishedCatalogEstimate:result})
}
