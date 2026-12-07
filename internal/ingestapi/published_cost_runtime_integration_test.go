package ingestapi

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/ledger"
)

func buildPublishedCostRuntime(t *testing.T) string {
	t.Helper()
	if os.Getenv("TEST_PUBLISHED_COST_RUNTIME") != "1" {
		return ""
	}
	ctx,cancel:=context.WithTimeout(context.Background(),90*time.Second)
	defer cancel()
	bin:=filepath.Join(t.TempDir(),"usage-query-api")
	if err:=exec.CommandContext(ctx,"go","build","-o",bin,"../../cmd/usage-query-api").Run();err!=nil {
		t.Fatal("usage-query-api fixture build failed")
	}
	return bin
}

// Start the actual binary on a disposable loopback port with only the
// fixture credential and scoped database login. Never print its environment.
func startPublishedCostRuntime(t *testing.T,bin,dsn,role,password string,credential Credential,enabled bool) (string,func(string,string,string,int) []byte,func()) {
	t.Helper()
	dbURL,err:=url.Parse(dsn)
	if err!=nil||dbURL.Host=="" {t.Fatal("invalid fixture database URL")}
	dbURL.User=url.UserPassword(role,password)
	q:=dbURL.Query()
	q.Del("user")
	q.Del("password")
	dbURL.RawQuery=q.Encode()
	listener,err:=net.Listen("tcp","127.0.0.1:0")
	if err!=nil {t.Fatal("fixture loopback port allocation failed")}
	addr:=listener.Addr().String()
	if err:=listener.Close();err!=nil {t.Fatal("fixture listener close failed")}
	ctx,cancel:=context.WithTimeout(context.Background(),45*time.Second)
	args:=[]string{"--listen",addr}
	if enabled {args=append(args,"--enable-published-cost")}
	cmd:=exec.CommandContext(ctx,bin,args...)
	cmd.Env=[]string{
		"USAGE_QUERY_DATABASE_URL="+dbURL.String(),
		"USAGE_QUERY_TOKEN="+credential.Token,
		"USAGE_QUERY_TENANT_ID="+credential.TenantID,
		"USAGE_QUERY_PROJECT_ID="+credential.ProjectID,
	}
	if err:=cmd.Start();err!=nil {cancel();t.Fatal("fixture runtime start failed")}
	done:=make(chan struct{})
	go func(){_ = cmd.Wait();close(done)}()
	stop:=func(){cancel();<-done}
	t.Cleanup(stop)
	client:=&http.Client{Timeout:7*time.Second,Transport:&http.Transport{Proxy:nil}}
	t.Cleanup(client.CloseIdleConnections)
	base:="http://"+addr
	window:="?from=2026-11-21T00:00:00Z&to=2026-11-21T02:00:00Z"
	deadline:=time.Now().Add(10*time.Second)
	for {
		select {case <-done:t.Fatal("fixture runtime exited before readiness");default:}
		req,err:=http.NewRequestWithContext(ctx,http.MethodGet,base+"/v1/usage-summary"+window,nil)
		if err!=nil {t.Fatal(err)}
		req.Header.Set("Authorization","Bearer "+credential.Token)
		resp,err:=client.Do(req)
		if err==nil {
			_ = resp.Body.Close()
			if resp.StatusCode==200 {break}
			t.Fatalf("unexpected runtime readiness status %d",resp.StatusCode)
		}
		if time.Now().After(deadline){t.Fatal("fixture runtime readiness timeout")}
		time.Sleep(50*time.Millisecond)
	}
	request:=func(method,path,token string,want int) []byte {
		t.Helper()
		select {case <-done:t.Fatal("fixture runtime exited");default:}
		req,err:=http.NewRequestWithContext(ctx,method,base+path,nil)
		if err!=nil {t.Fatal(err)}
		if token!="" {req.Header.Set("Authorization","Bearer "+token)}
		resp,err:=client.Do(req)
		if err!=nil {t.Fatal("fixture runtime HTTP request failed")}
		defer resp.Body.Close()
		body,err:=io.ReadAll(io.LimitReader(resp.Body,maxPublishedCostResponseBytes+1))
		if err!=nil||len(body)>maxPublishedCostResponseBytes||resp.StatusCode!=want||resp.Header.Get("Cache-Control")!="no-store" {
			t.Fatalf("runtime status=%d want=%d",resp.StatusCode,want)
		}
		return body
	}
	return base,request,stop
}

func assertPublishedRuntimeUsage(t *testing.T,request func(string,string,string,int) []byte,token string) {
	t.Helper()
	window:="?from=2026-11-21T00:00:00Z&to=2026-11-21T02:00:00Z"
	want:=ledger.UsageSummary{RequestCount:1,PromptTokens:"10",CompletionTokens:"3",TotalTokens:"13"}
	var summary ledger.UsageSummary
	if err:=json.Unmarshal(request("GET","/v1/usage-summary"+window,token,200),&summary);err!=nil||summary!=want {
		t.Fatal("runtime usage summary mismatch")
	}
	var models []ledger.ModelUsage
	if err:=json.Unmarshal(request("GET","/v1/usage-summary/models"+window,token,200),&models);err!=nil||len(models)!=1||models[0].Model!="model-a"||models[0].UsageSummary!=want {
		t.Fatal("runtime model usage mismatch")
	}
	var series []ledger.UsageBucket
	if err:=json.Unmarshal(request("GET","/v1/usage-summary/series"+window+"&granularity=hour",token,200),&series);err!=nil||len(series)!=2||series[0].RequestCount!=0||series[0].TotalTokens!="0"||series[1].UsageSummary!=want {
		t.Fatal("runtime usage series mismatch")
	}
}
