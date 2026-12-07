package costconsumer

import (
 "encoding/json"
 "fmt"
 "strings"
 "testing"
 "time"
)

func TestWireUnicode(t *testing.T) {
 e,from,to:=fixture()
 raw,err:=json.Marshal(e)
 if err!=nil {t.Fatal(err)}
 for _,tc:=range []struct{name,escaped,want string;valid bool}{
  {"lone high",`\ud800`,"",false},
  {"lone low",`\udfff`,"",false},
  {"high then ordinary",`\ud800\u0041`,"",false},
  {"two high",`\ud800\ud800`,"",false},
  {"valid pair",`\ud83d\ude00`,"😀",true},
  {"escaped backslash",`\\ud800`,`\ud800`,true},
  {"literal replacement",`\ufffd`,"�",true},
 } {t.Run(tc.name,func(t *testing.T){
  body:=strings.Replace(string(raw),"model-a",tc.escaped,1)
  got,err:=DecodeEvidence([]byte(body),e.TenantID,e.ProjectID,from,to)
  if tc.valid {if err!=nil||got.Windows[1].Estimate.Models[0].Model!=tc.want {t.Fatalf("valid Unicode rejected: %v",err)};return}
  if err!=ErrInvalidEvidence||got.Windows!=nil {t.Fatal("invalid Unicode accepted or partial evidence")}
 })}
}

func TestWireByteBoundaries(t *testing.T) {
 e,from,to:=fixture()
 raw,err:=json.Marshal(e)
 if err!=nil {t.Fatal(err)}
 for _,tc:=range []struct{name string;body []byte;valid bool}{
  {"cap minus one",append(append([]byte{},raw...),strings.Repeat(" ",MaxEvidenceBytes-len(raw)-1)...),true},
  {"exact cap",append(append([]byte{},raw...),strings.Repeat(" ",MaxEvidenceBytes-len(raw))...),true},
  {"cap plus one",append(append([]byte{},raw...),strings.Repeat(" ",MaxEvidenceBytes-len(raw)+1)...),false},
  {"truncated",raw[:len(raw)-1],false},
 } {t.Run(tc.name,func(t *testing.T){
  got,err:=DecodeEvidence(tc.body,e.TenantID,e.ProjectID,from,to)
  if tc.valid {if err!=nil||got.TotalCost!=e.TotalCost {t.Fatalf("valid boundary rejected: %v",err)};return}
  if err!=ErrInvalidEvidence||got.Windows!=nil {t.Fatal("invalid boundary accepted or partial evidence")}
 })}
}

func TestWireCardinality(t *testing.T) {
 for _,tc:=range []struct{name string;windows,models int;valid bool}{
  {"128 windows",128,0,true},{"129 windows",129,0,false},
  {"100 models",1,100,true},{"101 models",1,101,false},
 } {t.Run(tc.name,func(t *testing.T){
  e,from,_:=fixture()
  e.To=from.Add(time.Duration(tc.windows)*time.Minute)
  e.TotalCost="0.000000000000"
  base:=e.Windows[0].Estimate
  base.Models=make([]Model,0,tc.models)
  for i:=0;i<tc.models;i++ {base.Models=append(base.Models,Model{Model:fmt.Sprintf("model-%d",i),InputCost:e.TotalCost,OutputCost:e.TotalCost,TotalCost:e.TotalCost})}
  e.Windows=make([]Window,0,tc.windows)
  for i:=0;i<tc.windows;i++ {start:=from.Add(time.Duration(i)*time.Minute);e.Windows=append(e.Windows,Window{PublicationID:int64(i+1),From:start,To:start.Add(time.Minute),Estimate:base})}
  raw,err:=json.Marshal(e)
  if err!=nil {t.Fatal(err)}
  got,err:=DecodeEvidence(raw,e.TenantID,e.ProjectID,from,e.To)
  if tc.valid {if err!=nil||len(got.Windows)!=tc.windows {t.Fatalf("valid cardinality rejected: %v",err)};return}
  if err!=ErrInvalidEvidence||got.Windows!=nil {t.Fatal("invalid cardinality accepted or partial evidence")}
 })}
}
