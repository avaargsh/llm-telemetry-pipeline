package ingestapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/finops"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

// Use valid catalog evidence and actual cost calculation, not an oversized
// synthetic JSON blob. One hundred long model identities across 32 periods
// exceeds the wire cap while remaining within the estimator's input limits.
func TestPublishedCostQueryResponseLimit(t *testing.T) {
	credential := costQueryCredential()
	table := finops.PriceTable{Version:"v1",Currency:"USD",Rates:make([]finops.ModelRate,0,100)}
	models := make([]ledger.ModelUsage,0,100)
	for i:=0;i<100;i++ {
		model := fmt.Sprintf("%03d-%s",i,strings.Repeat("a",490))
		table.Rates=append(table.Rates,finops.ModelRate{Model:model,InputPerMillion:"1",OutputPerMillion:"2"})
		models=append(models,ledger.ModelUsage{Model:model,UsageSummary:ledger.UsageSummary{RequestCount:1,PromptTokens:"10",CompletionTokens:"3",TotalTokens:"13"}})
	}
	payload,err:=finops.CanonicalTariffPayload(table)
	if err!=nil {t.Fatal(err)}
	rates,err:=json.Marshal(payload.Table.Rates)
	if err!=nil {t.Fatal(err)}
	periodCount:=1
	h,err:=NewPublishedCostQueryHandler(costSnapshotFunc(func(_ context.Context,_,_ string,from,to time.Time)([]ledger.CatalogUsageWindow,error){
		result:=make([]ledger.CatalogUsageWindow,0,periodCount)
		for i:=0;i<periodCount;i++ {
			start,end:=from.Add(time.Duration(i)*time.Minute),from.Add(time.Duration(i+1)*time.Minute)
			if i==periodCount-1 {end=to}
			result=append(result,ledger.CatalogUsageWindow{
				Publication:ledger.PriceEffectivePeriodRecord{PublicationID:int64(i+1),PriceVersion:"v1",PriceFingerprint:payload.Fingerprint,EffectiveFrom:start,EffectiveTo:end},
				Payload:ledger.PriceTariffPayloadRecord{Version:"v1",Fingerprint:payload.Fingerprint,SchemaVersion:1,Currency:"USD",RatesJSON:rates},
				Usage:ledger.ModelWindowCapture{ModelQueryWindow:ledger.ModelQueryWindow{From:start,To:end},Models:models},
			})
		}
		return result,nil
	}),credential)
	if err!=nil {t.Fatal(err)}
	for _,tc:=range []struct{periods,status int}{{1,200},{32,422},{1,200}} {
		periodCount=tc.periods
		rr:=httptest.NewRecorder()
		h.ServeHTTP(rr,costRequest("GET",publishedPath,credential.Token))
		if rr.Code!=tc.status||rr.Body.Len()>maxPublishedCostResponseBytes {t.Fatalf("periods=%d status=%d bytes=%d",tc.periods,rr.Code,rr.Body.Len())}
		if tc.status==422 && rr.Body.String()!="{\"error\":\"cost_query_limit_exceeded\"}\n" {t.Fatal("oversized estimate leaked partial cost")}
		if tc.status==200 {
			var got publishedCostResponse
			if err:=json.Unmarshal(rr.Body.Bytes(),&got);err!=nil||len(got.Windows)!=1||got.TotalCost!="0.001600000000" {t.Fatal("unexpected bounded cost response")}
		}
	}
}
