package finops

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

type catalogCostReaderFunc func(context.Context, string, string, time.Time, time.Time) ([]ledger.CatalogUsageWindow, error)

func (f catalogCostReaderFunc) CatalogUsageSnapshot(ctx context.Context, tenant, project string, from, to time.Time) ([]ledger.CatalogUsageWindow, error) {
	return f(ctx, tenant, project, from, to)
}

func catalogCostFixture(t *testing.T) (time.Time, time.Time, []ledger.CatalogUsageWindow) {
	t.Helper()
	start := time.Date(2026, 11, 21, 0, 0, 0, 0, time.UTC)
	end := start.Add(2*time.Hour)
	payload, err := CanonicalTariffPayload(PriceTable{Version:"v1",Currency:"USD",Rates:[]ModelRate{{Model:"model-a",InputPerMillion:"1",OutputPerMillion:"2"}}})
	if err != nil { t.Fatal(err) }
	rates, err := json.Marshal(payload.Table.Rates)
	if err != nil { t.Fatal(err) }
	mid := start.Add(time.Hour)
	windows := []ledger.CatalogUsageWindow{
		{Publication:ledger.PriceEffectivePeriodRecord{PublicationID:1,PriceVersion:"v1",PriceFingerprint:payload.Fingerprint,EffectiveFrom:start.Add(-time.Hour),EffectiveTo:mid},Payload:ledger.PriceTariffPayloadRecord{Version:"v1",Fingerprint:payload.Fingerprint,SchemaVersion:1,Currency:"USD",RatesJSON:rates},Usage:ledger.ModelWindowCapture{ModelQueryWindow:ledger.ModelQueryWindow{From:start,To:mid},Models:[]ledger.ModelUsage{}}},
		{Publication:ledger.PriceEffectivePeriodRecord{PublicationID:2,PriceVersion:"v1",PriceFingerprint:payload.Fingerprint,EffectiveFrom:mid,EffectiveTo:end.Add(time.Hour)},Payload:ledger.PriceTariffPayloadRecord{Version:"v1",Fingerprint:payload.Fingerprint,SchemaVersion:1,Currency:"USD",RatesJSON:rates},Usage:ledger.ModelWindowCapture{ModelQueryWindow:ledger.ModelQueryWindow{From:mid,To:end},Models:[]ledger.ModelUsage{{Model:"model-a",UsageSummary:ledger.UsageSummary{RequestCount:1,PromptTokens:"10",CompletionTokens:"3",TotalTokens:"13"}}}}},
	}
	return start,end,windows
}

func TestEstimatePublishedCatalogSingleSnapshot(t *testing.T) {
	from,to,windows := catalogCostFixture(t)
	calls := 0
	got,err := EstimatePublishedCatalog(context.Background(),catalogCostReaderFunc(func(_ context.Context,tenant,project string,f,e time.Time)([]ledger.CatalogUsageWindow,error){
		calls++
		if tenant!="tenant" || project!="project" || !f.Equal(from) || !e.Equal(to) { t.Fatal("wrong scoped capture") }
		return windows,nil
	}),"tenant","project",from,to)
	if err!=nil || calls!=1 || len(got.Windows)!=2 { t.Fatalf("unexpected result: %+v %v calls=%d",got,err,calls) }
	if got.TotalCost!="0.000016000000" || got.Windows[0].Estimate.TotalCost!="0.000000000000" || got.Windows[1].PublicationID!=2 || got.Windows[1].Estimate.PriceFingerprint!=windows[1].Payload.Fingerprint {
		t.Fatalf("wrong cost or publication identity: %+v",got)
	}
}

func TestEstimatePublishedCatalogRejectsIncompleteOrInvalidEvidence(t *testing.T) {
	for _,tc:=range []struct{name string; mutate func([]ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow}{
		{"empty",func(_ []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{return nil}},
		{"gap",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{return w[:1]}},
		{"nil-usage",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Usage.Models=nil;return w}},
		{"tampered-payload",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Payload.RatesJSON=[]byte(`[{"model":"model-a","input_per_million":"9","output_per_million":"2"}]`);return w}},
		{"version-mismatch",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Payload.Version="other";return w}},
		{"publication-mismatch",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Publication.PriceFingerprint="different";return w}},
		{"duplicate-publication",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Publication.PublicationID=1;return w}},
		{"wrong-window",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Usage.From=w[0].Usage.From;return w}},
		{"overlap",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Publication.EffectiveFrom=w[1].Publication.EffectiveFrom.Add(-time.Minute);return w}},
		{"missing-rate",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Usage.Models[0].Model="other";return w}},
		{"wrong-schema",func(w []ledger.CatalogUsageWindow) []ledger.CatalogUsageWindow{w[1].Payload.SchemaVersion=2;return w}},
	}{
		t.Run(tc.name,func(t *testing.T){
			from,to,w:=catalogCostFixture(t)
			got,err:=EstimatePublishedCatalog(context.Background(),catalogCostReaderFunc(func(context.Context,string,string,time.Time,time.Time)([]ledger.CatalogUsageWindow,error){return tc.mutate(w),nil}),"tenant","project",from,to)
			if err==nil || !reflect.DeepEqual(got,PublishedCatalogEstimate{}) {t.Fatal("expected zero result on rejection")}
		})
	}
	from,to,_:=catalogCostFixture(t)
	want:=errors.New("snapshot unavailable")
	got,err:=EstimatePublishedCatalog(context.Background(),catalogCostReaderFunc(func(context.Context,string,string,time.Time,time.Time)([]ledger.CatalogUsageWindow,error){return nil,want}),"tenant","project",from,to)
	if !errors.Is(err,want)||!reflect.DeepEqual(got,PublishedCatalogEstimate{}){t.Fatal("snapshot failure was not preserved")}
}
