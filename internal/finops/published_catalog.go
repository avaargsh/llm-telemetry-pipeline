package finops

import (
	"context"
	"encoding/json"
	"math/big"
	"strings"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

// CatalogUsageReader provides published tariff and usage in one scoped snapshot.
type CatalogUsageReader interface {
	CatalogUsageSnapshot(context.Context,string,string,time.Time,time.Time)([]ledger.CatalogUsageWindow,error)
}

var _ CatalogUsageReader = (*ledger.ScopedUsageReader)(nil)

type PublishedWindowCost struct {
	PublicationID int64 `json:"publication_id"`
	From time.Time `json:"from"`
	To time.Time `json:"to"`
	Estimate CostEstimate `json:"estimate"`
}

type PublishedCatalogEstimate struct {
	From time.Time `json:"from"`
	To time.Time `json:"to"`
	Currency string `json:"currency"`
	Windows []PublishedWindowCost `json:"windows"`
	TotalCost string `json:"total_cost"`
}

// EstimatePublishedCatalog uses one authoritative catalog/usage capture,
// recomputes tariff fingerprints and prices each exact half-open interval.
// Repeated publications of the same immutable version are valid. A missing
// interval, payload or usage breakdown fails the entire estimate. No caller
// price table is accepted, and no invoice or ledger mutation is performed.
func EstimatePublishedCatalog(ctx context.Context,reader CatalogUsageReader,tenant,project string,from,to time.Time)(PublishedCatalogEstimate,error) {
	if reader==nil || strings.TrimSpace(tenant)=="" || strings.TrimSpace(project)=="" ||
		!validPriceInstant(from)||!validPriceInstant(to)||!from.Before(to)||to.Sub(from)>ledger.MaxUsageWindow {
		return PublishedCatalogEstimate{},ErrInvalidEstimate
	}
	captures,err:=reader.CatalogUsageSnapshot(ctx,tenant,project,from,to)
	if err!=nil{return PublishedCatalogEstimate{},err}
	if len(captures)==0||len(captures)>MaxPricePeriods{return PublishedCatalogEstimate{},ErrPriceCoverage}
	result:=PublishedCatalogEstimate{From:from.UTC(),To:to.UTC(),Currency:"USD",Windows:make([]PublishedWindowCost,0,len(captures))}
	cursor:=from.UTC()
	total:=new(big.Int)
	publications:=make(map[int64]bool,len(captures))
	versions:=make(map[string]string,len(captures))
	for _,c:=range captures {
		p:=c.Publication
		start,end:=p.EffectiveFrom.UTC(),p.EffectiveTo.UTC()
		if !validPriceInstant(start)||!validPriceInstant(end)||!start.Before(end)||!start.Before(to)||!end.After(from) {
			return PublishedCatalogEstimate{},ErrPriceCoverage
		}
		if start.Before(from){start=from.UTC()}
		if end.After(to){end=to.UTC()}
		if !start.Equal(cursor)||!start.Before(end)||p.PublicationID<=0||publications[p.PublicationID] {
			return PublishedCatalogEstimate{},ErrPriceCoverage
		}
		if !c.Usage.From.Equal(start)||!c.Usage.To.Equal(end)||c.Usage.Models==nil {
			return PublishedCatalogEstimate{},ErrUsageWindowMismatch
		}
		if c.Payload.SchemaVersion!=1 {return PublishedCatalogEstimate{},ErrInvalidEstimate}
		var rates []ModelRate
		if json.Unmarshal(c.Payload.RatesJSON,&rates)!=nil||rates==nil{return PublishedCatalogEstimate{},ErrInvalidEstimate}
		payload,err:=CanonicalTariffPayload(PriceTable{Version:c.Payload.Version,Currency:c.Payload.Currency,Rates:rates})
		if err!=nil{return PublishedCatalogEstimate{},err}
		if p.PriceVersion!=payload.Table.Version||p.PriceFingerprint!=payload.Fingerprint||c.Payload.Fingerprint!=payload.Fingerprint {
			return PublishedCatalogEstimate{},ledger.ErrPriceVersionMismatch
		}
		if old,ok:=versions[p.PriceVersion];ok&&old!=payload.Fingerprint{return PublishedCatalogEstimate{},ledger.ErrPriceVersionMismatch}
		estimate,err:=Estimate(c.Usage.Models,payload.Table)
		if err!=nil{return PublishedCatalogEstimate{},err}
		n,ok:=new(big.Int).SetString(strings.Replace(estimate.TotalCost,".","",1),10)
		if !ok{return PublishedCatalogEstimate{},ErrInvalidEstimate}
		total.Add(total,n)
		result.Windows=append(result.Windows,PublishedWindowCost{PublicationID:p.PublicationID,From:start,To:end,Estimate:estimate})
		publications[p.PublicationID]=true
		versions[p.PriceVersion]=payload.Fingerprint
		cursor=end
	}
	if !cursor.Equal(to){return PublishedCatalogEstimate{},ErrPriceCoverage}
	result.TotalCost=formatCost(total)
	return result,nil
}
