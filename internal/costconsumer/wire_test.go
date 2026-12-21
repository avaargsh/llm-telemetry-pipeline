package costconsumer

import (
 "encoding/json"
 "strings"
 "testing"
)

func TestDecodeEvidence(t *testing.T) {
 e,from,to:=fixture()
 raw,err:=json.Marshal(e)
 if err!=nil {t.Fatal(err)}
 good:=string(raw)
 replace:=func(a,b string)string {
  if !strings.Contains(good,a){t.Fatalf("fixture lacks %q",a)}
  return strings.Replace(good,a,b,1)
 }
 for _,tc:=range []struct{name,body string;valid bool}{
  {"exact",good,true},
  {"newline",good+"\n",true},
  {"duplicate",replace(`"tenant_id":"tenant-a"`,`"tenant_id":"other","tenant_id":"tenant-a"`),false},
  {"escaped duplicate",replace(`"tenant_id":"tenant-a"`,`"tenant_id":"other","tenant_\u0069d":"tenant-a"`),false},
  {"unknown",replace(`"tenant_id":`,`"unknown":1,"tenant_id":`),false},
  {"case alias",replace(`"tenant_id":`,`"Tenant_ID":`),false},
  {"missing",replace(`"price_source":"published_catalog",`,``),false},
  {"null scalar",replace(`"currency":"USD"`,`"currency":null`),false},
  {"null models",replace(`"models":[]`,`"models":null`),false},
  {"null estimate",replace(`"estimate":{`,`"estimate":null,"ignored":{`),false},
  {"nested duplicate",replace(`"publication_id":1`,`"publication_id":2,"publication_id":1`),false},
  {"nested unknown",replace(`"input_cost":`,`"extra":false,"input_cost":`),false},
  {"number amount",replace(`"total_cost":"0.000042000000"`,`"total_cost":0.000042`),false},
  {"noninteger id",replace(`"publication_id":1`,`"publication_id":1.0`),false},
  {"truncated fraction",replace(`2026-11-21T00:00:00Z`,`2026-11-21T00:00:00.0000000001Z`),false},
  {"offset alias",replace(`2026-11-21T00:00:00Z`,`2026-11-21T01:00:00+01:00`),false},
  {"trailing",good+`{}`,false},
  {"invalid UTF8",replace(`model-a`,"model-\xff"),false},
  {"oversize",good+strings.Repeat(" ",1<<20),false},
  {"arithmetic mismatch",replace(`"total_cost":"0.000042000000"`,`"total_cost":"0.000041000000"`),false},
 } {t.Run(tc.name,func(t *testing.T){
  got,err:=DecodeEvidence([]byte(tc.body),"tenant-a","project-a",from,to)
  if tc.valid {if err!=nil||got.TotalCost!=e.TotalCost {t.Fatalf("invalid success: %v",err)};return}
  if err!=ErrInvalidEvidence||got.Windows!=nil||got.TotalCost!="" {t.Fatalf("invalid evidence accepted or partial result: %v",err)}
 })}
}
