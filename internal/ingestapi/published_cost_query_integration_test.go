package ingestapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/event"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/finops"
	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestPublishedCostQueryRealPostgres(t *testing.T) {
	dsn:=os.Getenv("TEST_POSTGRES_DSN")
	if dsn=="" {t.Skip("TEST_POSTGRES_DSN not configured")}
	runtimeBin:=buildPublishedCostRuntime(t)
	admin,err:=sql.Open("pgx",dsn)
	if err!=nil {t.Fatal("open fixture database")}
	t.Cleanup(func(){_ = admin.Close()})
	ctx,cancel:=context.WithTimeout(context.Background(),45*time.Second)
	defer cancel()
	if err:=admin.PingContext(ctx);err!=nil {t.Fatal("fixture database unavailable")}
	suffix:=strings.ToLower(rand.Text())
	role,tenant,project:="m1310_reader_"+suffix,"m1310-"+suffix,"project-a"
	password:=rand.Text()
	ident:=pgx.Identifier{role}.Sanitize()
	exec:=func(q string,args ...any){
		t.Helper()
		if _,err:=admin.ExecContext(ctx,q,args...);err!=nil {t.Fatal("fixture SQL failed")}
	}
	exec("CREATE ROLE "+ident+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+password+"'")
	t.Cleanup(func(){
		c,stop:=context.WithTimeout(context.Background(),15*time.Second);defer stop()
		for _,q:=range []string{"DELETE FROM public.usage_query_scope_bindings WHERE login_role=$1","DELETE FROM public.event_outbox WHERE event_id IN (SELECT event_id FROM public.usage_ledger WHERE tenant_id=$1)","DELETE FROM public.usage_ledger WHERE tenant_id=$1"} {
			arg:=tenant
			if strings.Contains(q,"scope_bindings"){arg=role}
			if _,err:=admin.ExecContext(c,q,arg);err!=nil {t.Error("fixture cleanup failed")}
		}
		if _,err:=admin.ExecContext(c,"REVOKE llm_telemetry_usage_query_reader FROM "+ident);err!=nil {t.Error("fixture role revoke failed")}
		if _,err:=admin.ExecContext(c,"DROP ROLE "+ident);err!=nil {t.Error("fixture role cleanup failed")}
	})
	exec("GRANT llm_telemetry_usage_query_reader TO "+ident)
	exec("INSERT INTO public.usage_query_scope_bindings(login_role,tenant_id,project_id) VALUES ($1,$2,$3)",role,tenant,project)
	start:=time.Date(2026,11,21,0,0,0,0,time.UTC)
	mid,end:=start.Add(time.Hour),start.Add(2*time.Hour)
	ids:=make([]int64,0,2)
	fingerprints:=make([]string,0,2)
	for i,v:=range []string{"v1","v2"} {
		rates:=finops.ModelRate{Model:"model-a",InputPerMillion:"1",OutputPerMillion:"2"}
		if i==1 {rates.InputPerMillion="3";rates.OutputPerMillion="4"}
		table:=finops.PriceTable{Version:v,Currency:"USD",Rates:[]finops.ModelRate{rates}}
		payload,err:=finops.CanonicalTariffPayload(table)
		if err!=nil {t.Fatal(err)}
		exec("INSERT INTO public.price_version_registry(tenant_id,project_id,price_version,price_fingerprint) VALUES ($1,$2,$3,$4)",tenant,project,v,payload.Fingerprint)
		if _,err:=finops.RegisterTariffPayload(ctx,admin,tenant,project,table);err!=nil {t.Fatal("register tariff fixture")}
		record,err:=finops.PublishTariffPeriod(ctx,admin,finops.PricePeriodPublication{TenantID:tenant,ProjectID:project,PriceVersion:v,EffectiveFrom:start.Add(time.Duration(i)*time.Hour),EffectiveTo:start.Add(time.Duration(i+1)*time.Hour),Reason:"HTTP integration fixture"})
		if err!=nil {t.Fatal("publish tariff fixture")}
		ids=append(ids,record.PublicationID)
		fingerprints=append(fingerprints,payload.Fingerprint)
	}
	for i,scope:=range []string{project,"project-b"} {
		e,err:=event.SyntheticUsageEvent(tenant,i,mid)
		if err!=nil {t.Fatal(err)}
		e.TenantID,e.ProjectID,e.Timestamp=tenant,scope,mid
		e.Model,e.PromptTokens,e.CompletionTokens="model-a",10,3
		if err:=e.Seal();err!=nil {t.Fatal(err)}
		if result,err:=(&ledger.Store{DB:admin}).Record(ctx,e);err!=nil||result!=ledger.Created {t.Fatal("record fixture usage")}
	}
	cfg,err:=pgx.ParseConfig(dsn)
	if err!=nil {t.Fatal("invalid fixture DSN")}
	cfg.User,cfg.Password=role,password
	db:=stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(1)
	t.Cleanup(func(){_ = db.Close()})
	reader,err:=ledger.NewScopedUsageReader(ctx,db,tenant,project)
	if err!=nil {t.Fatal("fixture scope readiness")}
	token:=strings.Repeat("q",32)
	h,err:=NewPublishedCostQueryHandler(reader,Credential{Token:token,TenantID:tenant,ProjectID:project})
	if err!=nil {t.Fatal(err)}
	server:=httptest.NewServer(h)
	defer server.Close()
	client:=server.Client()
	client.Timeout=8*time.Second
	request:=func(to time.Time,extra,auth string,want int) []byte {
		t.Helper()
		url:=server.URL+"/v1/usage-cost/published?from="+start.Format(time.RFC3339)+"&to="+to.Format(time.RFC3339)+extra
		req,err:=http.NewRequestWithContext(ctx,http.MethodGet,url,nil)
		if err!=nil {t.Fatal(err)}
		if auth!="" {req.Header.Set("Authorization","Bearer "+auth)}
		resp,err:=client.Do(req)
		if err!=nil {t.Fatal("HTTP fixture request failed")}
		defer resp.Body.Close()
		body,err:=io.ReadAll(io.LimitReader(resp.Body,maxPublishedCostResponseBytes+1))
		if err!=nil||len(body)>maxPublishedCostResponseBytes||resp.StatusCode!=want||resp.Header.Get("Cache-Control")!="no-store" {t.Fatalf("unexpected HTTP status %d",resp.StatusCode)}
		return body
	}
	var got publishedCostResponse
	if err:=json.Unmarshal(request(end,"",token,200),&got);err!=nil {t.Fatal(err)}
	if got.TenantID!=tenant||got.ProjectID!=project||got.PriceSource!="published_catalog"||got.TotalCost!="0.000042000000"||len(got.Windows)!=2||got.Windows[0].Estimate.TotalCost!="0.000000000000"||got.Windows[1].Estimate.TotalCost!="0.000042000000" {t.Fatal("incorrect scoped cost")}
	for i,w:=range got.Windows {
		if w.PublicationID!=ids[i]||w.Estimate.PriceFingerprint!=fingerprints[i] {t.Fatal("lost publication evidence")}
	}
	var runtimeRequest func(string,string,string,int) []byte
	runtimePath:="/v1/usage-cost/published?from=2026-11-21T00:00:00Z&to=2026-11-21T02:00:00Z"
	if runtimeBin!="" {
		credential:=Credential{Token:token,TenantID:tenant,ProjectID:project}
		disabled,stop:=startPublishedCostRuntime(t,runtimeBin,dsn,role,password,credential,false)
		disabled("GET",runtimePath,token,404)
		assertPublishedRuntimeUsage(t,disabled,token)
		stop()
		enabled,stopEnabled:=startPublishedCostRuntime(t,runtimeBin,dsn,role,password,credential,true)
		defer stopEnabled()
		runtimeRequest=enabled
		assertPublishedRuntimeUsage(t,enabled,token)
		var actual publishedCostResponse
		if err:=json.Unmarshal(enabled("GET",runtimePath,token,200),&actual);err!=nil {t.Fatal(err)}
		wantJSON,_:=json.Marshal(got)
		actualJSON,_:=json.Marshal(actual)
		if string(wantJSON)!=string(actualJSON) {t.Fatal("runtime cost evidence differs from handler")}
		enabled("GET",runtimePath,"",401)
		enabled("GET",runtimePath,strings.Repeat("x",32),401)
		enabled("POST",runtimePath,token,405)
		enabled("GET",runtimePath+"&project_id=project-b",token,400)
		enabled("GET","/v1/usage-cost/published/",token,404)
		enabled("GET","/v1/usage-cost/published?from=2026-11-21T00:00:00.0000000001Z&to=2026-11-21T02:00:00Z",token,400)
		enabled("GET","/v1/usage-cost/published?from=2026-11-21T00:00:00Z&to=2026-11-21T03:00:00Z",token,503)
	}
	request(end,"&project_id=project-b",token,400)
	request(end,"","",401)
	if string(request(end.Add(time.Hour),"",token,503))!="{\"error\":\"cost_query_unavailable\"}\n" {t.Fatal("coverage error leaked details")}
	exec("DELETE FROM public.usage_query_scope_bindings WHERE login_role=$1",role)
	if string(request(end,"",token,503))!="{\"error\":\"cost_query_unavailable\"}\n" {t.Fatal("revocation not enforced")}
	if runtimeRequest!=nil {
		if string(runtimeRequest("GET",runtimePath,token,503))!="{\"error\":\"cost_query_unavailable\"}\n" {t.Fatal("runtime revocation not enforced")}
		runtimeRequest("GET","/v1/usage-summary?from=2026-11-21T00:00:00Z&to=2026-11-21T02:00:00Z",token,503)
	}
	exec("INSERT INTO public.usage_query_scope_bindings(login_role,tenant_id,project_id) VALUES ($1,$2,$3)",role,tenant,"project-b")
	if string(request(end,"",token,503))!="{\"error\":\"cost_query_unavailable\"}\n" {t.Fatal("reassignment not enforced")}
	if runtimeRequest!=nil {
		if string(runtimeRequest("GET",runtimePath,token,503))!="{\"error\":\"cost_query_unavailable\"}\n" {t.Fatal("runtime reassignment not enforced")}
		t.Log("PASS real published cost runtime: default disabled, opt-in, legacy usage, exact evidence, scope and revocation")
	}
	t.Log("PASS real published cost HTTP: exact JSON, boundary, project isolation, coverage, revocation and reassignment")
}
