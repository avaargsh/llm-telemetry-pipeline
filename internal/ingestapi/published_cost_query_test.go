package ingestapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/finops"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

const publishedPath = "/v1/usage-cost/published?from=2026-11-21T00:00:00Z&to=2026-11-21T01:00:00Z"

type costSnapshotFunc func(context.Context, string, string, time.Time, time.Time) ([]ledger.CatalogUsageWindow, error)

func (f costSnapshotFunc) CatalogUsageSnapshot(ctx context.Context, tenant, project string, from, to time.Time) ([]ledger.CatalogUsageWindow, error) {
	return f(ctx, tenant, project, from, to)
}

func costQueryCredential() Credential {
	return Credential{Token: strings.Repeat("q", 32), TenantID: "tenant-a", ProjectID: "project-a"}
}

func costRequest(method, path, token string) *http.Request {
	r := httptest.NewRequest(method, path, nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return r
}

func TestPublishedCostQueryValidation(t *testing.T) {
	credential := costQueryCredential()
	calls := 0
	h, err := NewPublishedCostQueryHandler(costSnapshotFunc(func(context.Context, string, string, time.Time, time.Time) ([]ledger.CatalogUsageWindow, error) {
		calls++
		return nil, errors.New("unexpected reader call")
	}), credential)
	if err != nil { t.Fatal(err) }
	for _, tc := range []struct {
		name, method, path, token string
		status int
	}{
		{"wrong-route", "GET", "/v1/usage-summary", credential.Token, 404},
		{"method", "POST", publishedPath, credential.Token, 405},
		{"missing-auth", "GET", publishedPath, "", 401},
		{"wrong-auth", "GET", publishedPath, "other", 401},
		{"scope", "GET", publishedPath+"&project_id=other", credential.Token, 400},
		{"price", "GET", publishedPath+"&prices=other", credential.Token, 400},
		{"duplicate", "GET", publishedPath+"&from=2026-11-21T00:00:00Z", credential.Token, 400},
		{"bad-time", "GET", "/v1/usage-cost/published?from=bad&to=2026-11-21T01:00:00Z", credential.Token, 400},
		{"submicrosecond", "GET", "/v1/usage-cost/published?from=2026-11-21T00:00:00.000000001Z&to=2026-11-21T01:00:00Z", credential.Token, 400},
		{"utc-year-underflow", "GET", "/v1/usage-cost/published?from=0001-01-01T00:30:00%2B01:00&to=0001-01-01T01:30:00%2B01:00", credential.Token, 400},
		{"utc-year-overflow", "GET", "/v1/usage-cost/published?from=9999-12-31T22:30:00-01:00&to=9999-12-31T23:30:00-01:00", credential.Token, 400},
		{"truncated-fraction", "GET", "/v1/usage-cost/published?from=2026-11-21T00:00:00.0000000001Z&to=2026-11-21T01:00:00Z", credential.Token, 400},
		{"too-long", "GET", "/v1/usage-cost/published?from=2026-11-21T00:00:00Z&to=2027-01-01T00:00:00Z", credential.Token, 400},
		{"long-query", "GET", publishedPath+"&x="+strings.Repeat("a",512), credential.Token, 400},
	}{
		t.Run(tc.name,func(t *testing.T){
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr,costRequest(tc.method,tc.path,tc.token))
			if rr.Code!=tc.status || calls!=0 || rr.Header().Get("Cache-Control")!="no-store" { t.Fatalf("status=%d calls=%d",rr.Code,calls) }
		})
	}
	rr := httptest.NewRecorder()
	r := costRequest("GET",publishedPath,credential.Token)
	r.Header.Add("Authorization","Bearer "+credential.Token)
	h.ServeHTTP(rr,r)
	if rr.Code!=401 || calls!=0 {t.Fatal("duplicate credentials accepted")}
}

func TestPublishedCostQueryExactEvidence(t *testing.T) {
	credential:=costQueryCredential()
	table:=finops.PriceTable{Version:"v1",Currency:"USD",Rates:[]finops.ModelRate{{Model:"model-a",InputPerMillion:"3",OutputPerMillion:"4"}}}
	payload,err:=finops.CanonicalTariffPayload(table)
	if err!=nil {t.Fatal(err)}
	rates,err:=json.Marshal(payload.Table.Rates)
	if err!=nil {t.Fatal(err)}
	calls:=0
	h,err:=NewPublishedCostQueryHandler(costSnapshotFunc(func(ctx context.Context,tenant,project string,from,to time.Time)([]ledger.CatalogUsageWindow,error){
		calls++
		if tenant!=credential.TenantID || project!=credential.ProjectID || to.Sub(from)!=time.Hour {t.Fatal("scope or window mismatch")}
		if deadline,ok:=ctx.Deadline();!ok||time.Until(deadline)>5*time.Second {t.Fatal("missing query deadline")}
		return []ledger.CatalogUsageWindow{{Publication:ledger.PriceEffectivePeriodRecord{PublicationID:7,PriceVersion:"v1",PriceFingerprint:payload.Fingerprint,EffectiveFrom:from,EffectiveTo:to},Payload:ledger.PriceTariffPayloadRecord{Version:"v1",Fingerprint:payload.Fingerprint,SchemaVersion:1,Currency:"USD",RatesJSON:rates},Usage:ledger.ModelWindowCapture{ModelQueryWindow:ledger.ModelQueryWindow{From:from,To:to},Models:[]ledger.ModelUsage{{Model:"model-a",UsageSummary:ledger.UsageSummary{RequestCount:1,PromptTokens:"10",CompletionTokens:"3",TotalTokens:"13"}}}}}},nil
	}),credential)
	if err!=nil {t.Fatal(err)}
	rr:=httptest.NewRecorder()
	h.ServeHTTP(rr,costRequest("GET",publishedPath,credential.Token))
	var got struct {
		TenantID string `json:"tenant_id"`
		ProjectID string `json:"project_id"`
		PriceSource string `json:"price_source"`
		finops.PublishedCatalogEstimate
	}
	dec:=json.NewDecoder(rr.Body)
	dec.DisallowUnknownFields()
	if err:=dec.Decode(&got);err!=nil {t.Fatal(err)}
	if rr.Code!=200||calls!=1||got.TenantID!=credential.TenantID||got.ProjectID!=credential.ProjectID||got.PriceSource!="published_catalog"||got.Currency!="USD"||got.TotalCost!="0.000042000000"||len(got.Windows)!=1||got.Windows[0].PublicationID!=7||got.Windows[0].Estimate.PriceFingerprint!=payload.Fingerprint {
		t.Fatalf("unexpected result: %+v status=%d",got,rr.Code)
	}
}

func TestPublishedCostQueryErrorContract(t *testing.T) {
	credential:=costQueryCredential()
	for _,tc:=range []struct{err error; status int; code string}{
		{ledger.ErrUsageModelLimit,422,"cost_query_limit_exceeded"},
		{ledger.ErrTooManyPricePeriods,422,"cost_query_limit_exceeded"},
		{ledger.ErrUsageQueryScope,503,"cost_query_unavailable"},
		{ledger.ErrCatalogCoverage,503,"cost_query_unavailable"},
		{ledger.ErrPriceVersionMismatch,503,"cost_query_unavailable"},
		{errors.New("private database detail"),503,"cost_query_unavailable"},
	}{
		h,err:=NewPublishedCostQueryHandler(costSnapshotFunc(func(context.Context,string,string,time.Time,time.Time)([]ledger.CatalogUsageWindow,error){return nil,tc.err}),credential)
		if err!=nil {t.Fatal(err)}
		rr:=httptest.NewRecorder()
		h.ServeHTTP(rr,costRequest("GET",publishedPath,credential.Token))
		if rr.Code!=tc.status||rr.Body.String()!="{\"error\":\""+tc.code+"\"}\n"||rr.Header().Get("Cache-Control")!="no-store" {t.Fatalf("status=%d body=%s",rr.Code,rr.Body.String())}
	}
}

func TestPublishedCostQueryOverloadAndCancellation(t *testing.T) {
	credential:=costQueryCredential()
	started:=make(chan struct{},2)
	release:=make(chan struct{})
	h,err:=NewPublishedCostQueryHandler(costSnapshotFunc(func(ctx context.Context,_ string,_ string,_ time.Time,_ time.Time)([]ledger.CatalogUsageWindow,error){
		started<-struct{}{}
		select{case <-release: case <-ctx.Done():}
		return nil,ledger.ErrCatalogCoverage
	}),credential)
	if err!=nil {t.Fatal(err)}
	done:=make(chan struct{},2)
	for i:=0;i<2;i++ {go func(){h.ServeHTTP(httptest.NewRecorder(),costRequest("GET",publishedPath,credential.Token));done<-struct{}{}}()}
	defer close(release)
	for i:=0;i<2;i++ {select{case <-started:case <-time.After(time.Second):t.Fatal("reader did not start")}}
	rr:=httptest.NewRecorder()
	h.ServeHTTP(rr,costRequest("GET",publishedPath,credential.Token))
	if rr.Code!=503||rr.Header().Get("Retry-After")!="1"||rr.Body.String()!="{\"error\":\"cost_query_busy\"}\n" {t.Fatal("overload not rejected")}
	ctx,cancel:=context.WithCancel(context.Background());cancel()
	rr=httptest.NewRecorder()
	h.ServeHTTP(rr,costRequest("GET",publishedPath,credential.Token).WithContext(ctx))
	if rr.Code!=503||rr.Body.String()!="{\"error\":\"cost_query_unavailable\"}\n" {t.Fatal("canceled request not rejected")}
}
