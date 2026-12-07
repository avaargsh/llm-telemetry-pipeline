package ingestapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/finops"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

const maxPublishedCostResponseBytes = 1 << 20

type publishedCostQueryHandler struct {
	reader finops.CatalogUsageReader
	principals []principal
	slots chan struct{}
}

type publishedCostResponse struct {
	TenantID string `json:"tenant_id"`
	ProjectID string `json:"project_id"`
	PriceSource string `json:"price_source"`
	finops.PublishedCatalogEstimate
}

// NewPublishedCostQueryHandler is an opt-in, single-project read-only
// handler. It is not mounted by the usage-query runtime in this slice.
// The reader must enforce the authenticated database scope independently.
func NewPublishedCostQueryHandler(reader finops.CatalogUsageReader, credential Credential) (http.Handler,error) {
	if reader==nil {return nil,errors.New("catalog usage reader is required")}
	principals,err:=newPrincipals([]Credential{credential})
	if err!=nil {return nil,err}
	return &publishedCostQueryHandler{reader:reader,principals:principals,slots:make(chan struct{},2)},nil
}

func (h *publishedCostQueryHandler) ServeHTTP(w http.ResponseWriter,r *http.Request) {
	w.Header().Set("Cache-Control","no-store")
	w.Header().Set("X-Content-Type-Options","nosniff")
	if r.URL.Path!="/v1/usage-cost/published" {writeError(w,404,"not_found");return}
	if r.Method!=http.MethodGet {w.Header().Set("Allow",http.MethodGet);writeError(w,405,"method_not_allowed");return}
	p:=authenticate(h.principals,r.Header)
	if p==nil {w.Header().Set("WWW-Authenticate","Bearer realm=\"usage-query\"");writeError(w,401,"unauthorized");return}
	if len(r.URL.RawQuery)>512||r.ContentLength!=0||len(r.TransferEncoding)!=0 {writeError(w,400,"invalid_cost_window");return}
	q,err:=url.ParseQuery(r.URL.RawQuery)
	if err!=nil||len(q)!=2||len(q["from"])!=1||len(q["to"])!=1 {writeError(w,400,"invalid_cost_window");return}
	from,fromErr:=time.Parse(time.RFC3339Nano,q.Get("from"))
	to,toErr:=time.Parse(time.RFC3339Nano,q.Get("to"))
	if fromErr!=nil||toErr!=nil||from.IsZero()||to.IsZero()||from.Year()<1||from.Year()>9999||to.Year()<1||to.Year()>9999||
		from.Nanosecond()%1000!=0||to.Nanosecond()%1000!=0||!from.Before(to)||to.Sub(from)>ledger.MaxUsageWindow {
		writeError(w,400,"invalid_cost_window");return
	}
	ctx,cancel:=context.WithTimeout(r.Context(),5*time.Second)
	defer cancel()
	if ctx.Err()!=nil {writeError(w,503,"cost_query_unavailable");return}
	select {
	case h.slots<-struct{}{}:
		defer func(){<-h.slots}()
	default:
		w.Header().Set("Retry-After","1")
		writeError(w,503,"cost_query_busy");return
	}
	result,err:=finops.EstimatePublishedCatalog(ctx,h.reader,p.tenantID,p.projectID,from.UTC(),to.UTC())
	if ctx.Err()!=nil {writeError(w,503,"cost_query_unavailable");return}
	if errors.Is(err,ledger.ErrUsageModelLimit)||errors.Is(err,ledger.ErrTooManyPricePeriods) {writeError(w,422,"cost_query_limit_exceeded");return}
	if err!=nil {writeError(w,503,"cost_query_unavailable");return}
	// Marshal before committing status or cost bytes. The estimator's model
	// and period limits bound the input; this separately caps wire output.
	body,err:=json.Marshal(publishedCostResponse{TenantID:p.tenantID,ProjectID:p.projectID,PriceSource:"published_catalog",PublishedCatalogEstimate:result})
	if err!=nil {writeError(w,503,"cost_query_unavailable");return}
	if len(body)+1>maxPublishedCostResponseBytes {writeError(w,422,"cost_query_limit_exceeded");return}
	if ctx.Err()!=nil {writeError(w,503,"cost_query_unavailable");return}
	w.Header().Set("Content-Type","application/json")
	w.WriteHeader(http.StatusOK)
	_,_=w.Write(append(body,'\n'))
}
