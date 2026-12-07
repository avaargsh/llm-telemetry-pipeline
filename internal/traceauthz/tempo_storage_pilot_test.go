package traceauthz

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

const tempoPilotTraceID = "0123456789abcdef0123456789abcdef"

type tempoStoragePilot struct {
	image, name, dir, queryURL, ingestURL string
	client *http.Client
}

func newTempoStoragePilot(t *testing.T, image string) *tempoStoragePilot {
	t.Helper()
	if !regexp.MustCompile("^grafana/tempo@sha256:[a-f0-9]{64}$").MatchString(image) {
		t.Fatal("Tempo storage test requires an official digest reference")
	}
	dir := t.TempDir()
	for _, sub := range []string{"wal", "blocks"} {
		if err := os.Mkdir(filepath.Join(dir, sub), 0700); err != nil {
			t.Fatal(err)
		}
	}
	// Keep listeners open while allocating distinct ports. They are released
	// immediately before container startup; this is a disposable host-only lab.
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners { _ = l.Close() }
	}()
	port := func() int {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil { t.Fatal(err) }
		listeners = append(listeners, l)
		return l.Addr().(*net.TCPAddr).Port
	}
	query, ingest, grpc, memberlist := port(), port(), port(), port()
	cfg := fmt.Sprintf("multitenancy_enabled: true\n"+
		"server:\n  http_listen_address: 127.0.0.1\n  http_listen_port: %d\n"+
		"  grpc_listen_address: 127.0.0.1\n  grpc_listen_port: %d\n"+
		"memberlist:\n  bind_addr: [127.0.0.1]\n  bind_port: %d\n"+
		"distributor:\n  receivers:\n    otlp:\n      protocols:\n        http:\n          endpoint: 127.0.0.1:%d\n"+
		"ingester:\n  lifecycler:\n    ring:\n      replication_factor: 1\n  flush_all_on_shutdown: true\n"+
		"query_frontend:\n  multi_tenant_queries_enabled: false\n"+
		"storage:\n  trace:\n    backend: local\n    wal:\n      path: /fixture/wal\n    local:\n      path: /fixture/blocks\n",
		query, grpc, memberlist, ingest)
	if err := os.WriteFile(filepath.Join(dir, "tempo.yaml"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	for _, l := range listeners { _ = l.Close() }
	p := &tempoStoragePilot{
		image: image, name: "m15-tempo-"+strconv.FormatInt(time.Now().UnixNano(),10), dir: dir,
		queryURL: fmt.Sprintf("http://127.0.0.1:%d",query),
		ingestURL: fmt.Sprintf("http://127.0.0.1:%d/v1/traces",ingest),
		client: &http.Client{Timeout: 5*time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	t.Cleanup(func() {
		ctx,cancel := context.WithTimeout(context.Background(),15*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx,"docker","rm","-f",p.name).Run()
		p.client.CloseIdleConnections()
	})
	p.start(t)
	return p
}

func (p *tempoStoragePilot) start(t *testing.T) {
	t.Helper()
	ctx,cancel := context.WithTimeout(context.Background(),90*time.Second)
	defer cancel()
	args := []string{"run","-d","--name",p.name,"--pull","never","--network","host",
		"--user",strconv.Itoa(os.Getuid())+":"+strconv.Itoa(os.Getgid()),
		"--cap-drop","ALL","--security-opt","no-new-privileges","--read-only","--tmpfs","/tmp",
		"-v",p.dir+":/fixture",p.image,"-target=all","-config.file=/fixture/tempo.yaml"}
	if out,err := exec.CommandContext(ctx,"docker",args...).CombinedOutput(); err != nil {
		t.Fatalf("Tempo start failed: %s",out)
	}
	for ctx.Err()==nil {
		req,_ := http.NewRequestWithContext(ctx,http.MethodGet,p.queryURL+"/ready",nil)
		resp,err := p.client.Do(req)
		if err==nil {
			resp.Body.Close()
			if resp.StatusCode==http.StatusOK { return }
		}
		time.Sleep(250*time.Millisecond)
	}
	logctx,stop := context.WithTimeout(context.Background(),5*time.Second)
	defer stop()
	out,_ := exec.CommandContext(logctx,"docker","logs","--tail","80",p.name).CombinedOutput()
	t.Fatalf("Tempo readiness failed: %s",out)
}

func (p *tempoStoragePilot) forward(r *http.Request, body []byte) error {
	req,err := http.NewRequestWithContext(r.Context(),http.MethodPost,p.ingestURL,bytes.NewReader(body))
	if err!=nil { return err }
	for _, key := range []string{"Content-Type","Content-Encoding","X-Scope-OrgID"} {
		for _, v := range r.Header.Values(key) { req.Header.Add(key,v) }
	}
	resp,err := p.client.Do(req)
	if err!=nil { return fmt.Errorf("Tempo ingest transport failed: %w",err) }
	defer resp.Body.Close()
	reply,err := io.ReadAll(io.LimitReader(resp.Body,65537))
	if err!=nil || len(reply)>65536 || resp.StatusCode!=http.StatusOK {
		return fmt.Errorf("Tempo ingest failed: status=%d",resp.StatusCode)
	}
	if err := validateTempoOTLPReply(reply); err != nil {
		return fmt.Errorf("%w (content-type=%q)", err, resp.Header.Get("Content-Type"))
	}
	return nil
}

// The OTLP proto explicitly treats an empty partial_success as full success.
// Accept only the empty response and canonical zero-valued encodings in this lab.
func validateTempoOTLPReply(reply []byte) error {
	for _, allowed := range [][]byte{nil, {0x0a, 0x00}, {0x0a, 0x02, 0x08, 0x00}, {0x0a, 0x02, 0x12, 0x00}, {0x0a, 0x04, 0x08, 0x00, 0x12, 0x00}, {0x0a, 0x04, 0x12, 0x00, 0x08, 0x00}} {
		if bytes.Equal(reply, allowed) {
			return nil
		}
	}
	return fmt.Errorf("Tempo OTLP acknowledgement was not an empty success (bytes=%d)", len(reply))
}

func TestTempoOTLPReply(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
		ok   bool
	}{
		{"empty", nil, true},
		{"empty-partial-success", []byte{0x0a, 0x00}, true},
		{"explicit-zero", []byte{0x0a, 0x02, 0x08, 0x00}, true},
		{"explicit-empty-message", []byte{0x0a, 0x02, 0x12, 0x00}, true},
		{"rejected", []byte{0x0a, 0x02, 0x08, 0x01}, false},
		{"warning", []byte{0x0a, 0x03, 0x12, 0x01, 'x'}, false},
		{"truncated", []byte{0x0a, 0x02, 0x08}, false},
		{"unknown", []byte{0x12, 0x00}, false},
		{"duplicate", []byte{0x0a, 0x00, 0x0a, 0x00}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if (validateTempoOTLPReply(tc.body) == nil) != tc.ok {
				t.Fatalf("unexpected ACK verdict for %x", tc.body)
			}
		})
	}
}

func (p *tempoStoragePilot) query(tenant string) (int,[]byte,error) {
	req,err := http.NewRequest(http.MethodGet,p.queryURL+"/api/traces/"+tempoPilotTraceID,nil)
	if err!=nil { return 0,nil,err }
	req.Header.Set("Accept","application/json")
	if tenant!="" { req.Header.Set("X-Scope-OrgID",tenant) }
	resp,err := p.client.Do(req)
	if err!=nil { return 0,nil,err }
	defer resp.Body.Close()
	body,err := io.ReadAll(io.LimitReader(resp.Body,1<<20+1))
	if err!=nil || len(body)>1<<20 { return resp.StatusCode,nil,fmt.Errorf("invalid bounded trace response") }
	return resp.StatusCode,body,nil
}

func tempoID(s string, size int) string {
	if b,err := hex.DecodeString(s); err==nil && len(b)==size { return hex.EncodeToString(b) }
	for _,enc := range []*base64.Encoding{base64.StdEncoding,base64.RawStdEncoding} {
		if b,err := enc.DecodeString(s); err==nil && len(b)==size { return hex.EncodeToString(b) }
	}
	return ""
}

// Validate exact trace/span identity and names, not merely the presence of
// a substring in a successful HTTP response.
func verifyTempoTenantTrace(body []byte, expected map[string]string) error {
	type span struct {
		TraceID string `json:"traceId"`
		SpanID string `json:"spanId"`
		Name string `json:"name"`
	}
	type batch struct {
		ScopeSpans []struct { Spans []span `json:"spans"` } `json:"scopeSpans"`
	}
	var result struct {
		Batches []batch `json:"batches"`
		ResourceSpans []batch `json:"resourceSpans"`
	}
	if err:=json.Unmarshal(body,&result); err!=nil { return fmt.Errorf("invalid trace JSON: %w",err) }
	if len(result.Batches)>0 && len(result.ResourceSpans)>0 { return fmt.Errorf("ambiguous trace envelope") }
	seen:=map[string]bool{}
	for _,b:=range append(result.Batches,result.ResourceSpans...) {
		for _,scope:=range b.ScopeSpans {
			for _,s:=range scope.Spans {
				id:=tempoID(s.SpanID,8)
				name,ok:=expected[id]
				if tempoID(s.TraceID,16)!=tempoPilotTraceID || !ok || seen[id] || name!=s.Name {
					return fmt.Errorf("unexpected, duplicate or cross-tenant span")
				}
				seen[id]=true
			}
		}
	}
	if len(seen)!=len(expected) { return fmt.Errorf("trace missing expected spans: got %d want %d",len(seen),len(expected)) }
	return nil
}

func TestVerifyTempoTenantTrace(t *testing.T) {
	good := `{"batches":[{"scopeSpans":[{"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"aaaaaaaaaaaaaaaa","name":"tenant-a-http-span"},{"traceId":"0123456789abcdef0123456789abcdef","spanId":"cccccccccccccccc","name":"tenant-a-grpc-span"}]}]}]}`
	expected:=map[string]string{"aaaaaaaaaaaaaaaa":"tenant-a-http-span","cccccccccccccccc":"tenant-a-grpc-span"}
	for _,tc:=range []struct{name,body string; ok bool}{
		{"exact",good,true},
		{"empty",`{}`,false},
		{"wrong-tenant",strings.ReplaceAll(good,"tenant-a-grpc-span","tenant-b-grpc-span"),false},
		{"wrong-trace",strings.ReplaceAll(good,tempoPilotTraceID,"11111111111111111111111111111111"),false},
		{"duplicate",strings.ReplaceAll(strings.ReplaceAll(good,"cccccccccccccccc","aaaaaaaaaaaaaaaa"),"tenant-a-grpc-span","tenant-a-http-span"),false},
		{"base64",strings.ReplaceAll(strings.ReplaceAll(good,"aaaaaaaaaaaaaaaa","qqqqqqqqqqo="),tempoPilotTraceID,"ASNFZ4mrze8BI0VniavN7w=="),true},
	} {
		t.Run(tc.name,func(t *testing.T){ if err:=verifyTempoTenantTrace([]byte(tc.body),expected); (err==nil)!=tc.ok { t.Fatalf("unexpected verification outcome: %v",err) } })
	}
}

func (p *tempoStoragePilot) verify(t *testing.T, project ...*projectRoutingPilot) {
	t.Helper()
	scopeA, scopeB := "Tenant-A", "Tenant-B"
	if len(project) == 1 {
		scopeA, scopeB = project[0].scopeA, project[0].scopeB
	}
	for _,tc:=range []struct{tenant string; spans map[string]string}{
		{scopeA,map[string]string{"aaaaaaaaaaaaaaaa":"tenant-a-http-span","cccccccccccccccc":"tenant-a-grpc-span"}},
		{scopeB,map[string]string{"bbbbbbbbbbbbbbbb":"tenant-b-http-span","dddddddddddddddd":"tenant-b-grpc-span"}},
	} {
		deadline:=time.Now().Add(45*time.Second)
		for {
			status,body,err:=p.query(tc.tenant)
			if err==nil && status==http.StatusOK {
				if err=verifyTempoTenantTrace(body,tc.spans); err==nil { break }
				// A partial read can converge; a wrong or extra span is never acceptable.
				if !strings.HasPrefix(err.Error(),"trace missing expected spans:") { t.Fatal(err) }
			}
			if time.Now().After(deadline) { t.Fatalf("scoped trace readback failed: tenant=%s status=%d err=%v",tc.tenant,status,err) }
			time.Sleep(500*time.Millisecond)
		}
	}
	for _,tc:=range []struct{tenant string; notFound bool}{{"Tenant-Forged",true},{"Tenant-Unknown",true},{"",false},{scopeA+"|"+scopeB,false}} {
		status,_,err:=p.query(tc.tenant)
		if err!=nil || (tc.notFound && status!=http.StatusNotFound) || (!tc.notFound && (status<400 || status>=500)) {
			t.Fatalf("tenant-negative query unexpectedly accepted or unavailable: tenant=%q status=%d err=%v",tc.tenant,status,err)
		}
	}
}

func TestEnvoyCollectorProjectStoragePilot(t *testing.T) {
	image := os.Getenv("TRACE_AUTHZ_TEMPO_IMAGE")
	if image == "" || os.Getenv("TRACE_AUTHZ_TEST_ADMIN_DSN") == "" {
		t.Skip("requires pinned Tempo image and disposable registry provisioner")
	}
	p := newTempoStoragePilot(t, image)
	project := &projectRoutingPilot{}
	runEnvoyCollectorMetadataPilot(t, p, project)
	p.verify(t, project)
	status, _, err := p.query(project.tenant)
	if err != nil || status != http.StatusNotFound {
		t.Fatalf("logical tenant unexpectedly has a trace: status=%d err=%v", status, err)
	}
	t.Log("PASS same-tenant cross-project Tempo readback: exact project identities and unmapped/forged selectors denied")
	verifyLivePrivateQuery(t, p, project, "before-replacement")
	// The ingest fixture has returned and its producers are gone. The human
	// membership mutations above must not move or erase either stored trace.
	p.replaceContainer(t)
	p.verify(t, project)
	status, _, err = p.query(project.tenant)
	if err != nil || status != http.StatusNotFound {
		t.Fatalf("logical tenant unexpectedly has a trace after replacement: status=%d err=%v", status, err)
	}
	t.Log("PASS same-tenant project storage replacement: exact scoped readback without replay")
	verifyLivePrivateQuery(t, p, project, "after-replacement")
	verifyEnvoyHumanQueryGateway(t, p, project)
	t.Log("PASS live PostgreSQL + Tempo private query: project-exclusive trace, final authorization and retained storage")
}

func TestEnvoyCollectorTempoStoragePilot(t *testing.T) {
	image:=os.Getenv("TRACE_AUTHZ_TEMPO_IMAGE")
	if image=="" { t.Skip("requires resolved Tempo image digest") }
	p:=newTempoStoragePilot(t,image)
	runEnvoyCollectorMetadataPilot(t,p)
	p.verify(t)
	t.Log("PASS Tempo same-Trace-ID scoped readback: exact four span identities, missing/unknown/forged/federated tenant denials")
	p.replaceContainer(t)
	p.verify(t)
	t.Log("PASS Tempo container replacement with retained local storage: scoped trace readback without replay")
}

func (p *tempoStoragePilot) replaceContainer(t *testing.T) {
	t.Helper()
	// Call only after the Collector, Envoy and relay have been torn down.
	ctx,cancel:=context.WithTimeout(context.Background(),45*time.Second)
	defer cancel()
	if out,err:=exec.CommandContext(ctx,"docker","stop","-t","30",p.name).CombinedOutput();err!=nil {t.Fatalf("Tempo stop failed: %s",out)}
	if out,err:=exec.CommandContext(ctx,"docker","rm",p.name).CombinedOutput();err!=nil {t.Fatalf("Tempo removal failed: %s",out)}
	p.client.CloseIdleConnections()
	p.start(t)
}
