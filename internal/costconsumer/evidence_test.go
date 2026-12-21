package costconsumer

import (
 "strings"
 "testing"
 "time"
)

func fixture() (Evidence, time.Time, time.Time) {
 from := time.Date(2026,11,21,0,0,0,0,time.UTC)
 mid, to := from.Add(time.Hour), from.Add(2*time.Hour)
 fp := "sha256:"+strings.Repeat("a",64)
 return Evidence{TenantID:"tenant-a",ProjectID:"project-a",PriceSource:"published_catalog",Currency:"USD",From:from,To:to,TotalCost:"0.000042000000",Windows:[]Window{
 {PublicationID:1,From:from,To:mid,Estimate:Estimate{Currency:"USD",PriceVersion:"v1",PriceFingerprint:fp,Models:[]Model{},TotalCost:"0.000000000000"}},
 {PublicationID:2,From:mid,To:to,Estimate:Estimate{Currency:"USD",PriceVersion:"v2",PriceFingerprint:fp,Models:[]Model{{Model:"model-a",InputCost:"0.000030000000",OutputCost:"0.000012000000",TotalCost:"0.000042000000"}},TotalCost:"0.000042000000"}},
 }},from,to
}

func TestValidateEvidence(t *testing.T) {
 for _,tc:=range []struct{name string; mutate func(*Evidence); valid bool}{
 {"exact",func(*Evidence){},true},
 {"zero",func(e *Evidence){e.Windows[1].Estimate.Models=[]Model{}; e.Windows[1].Estimate.TotalCost="0.000000000000";e.TotalCost="0.000000000000"},true},
 {"wrong scope",func(e *Evidence){e.ProjectID="project-b"},false},
 {"wrong source",func(e *Evidence){e.PriceSource="caller"},false},
 {"wrong currency",func(e *Evidence){e.Windows[1].Estimate.Currency="EUR"},false},
 {"missing windows",func(e *Evidence){e.Windows=nil},false},
 {"missing models",func(e *Evidence){e.Windows[0].Estimate.Models=nil},false},
 {"gap",func(e *Evidence){e.Windows[1].From=e.Windows[1].From.Add(time.Microsecond)},false},
 {"duplicate publication",func(e *Evidence){e.Windows[1].PublicationID=1},false},
 {"bad fingerprint",func(e *Evidence){e.Windows[1].Estimate.PriceFingerprint="bad"},false},
 {"inconsistent version",func(e *Evidence){e.Windows[1].Estimate.PriceVersion="v1";e.Windows[1].Estimate.PriceFingerprint="sha256:"+strings.Repeat("b",64)},false},
 {"duplicate model",func(e *Evidence){e.Windows[1].Estimate.Models=append(e.Windows[1].Estimate.Models,e.Windows[1].Estimate.Models[0])},false},
 {"model mismatch",func(e *Evidence){e.Windows[1].Estimate.Models[0].TotalCost="0.000041000000"},false},
 {"window mismatch",func(e *Evidence){e.Windows[1].Estimate.TotalCost="0.000041000000"},false},
 {"total mismatch",func(e *Evidence){e.TotalCost="0.000041000000"},false},
 {"noncanonical",func(e *Evidence){e.TotalCost="00.000042000000"},false},
 {"exponent",func(e *Evidence){e.TotalCost="4.2e-5"},false},
 {"negative",func(e *Evidence){e.TotalCost="-0.000042000000"},false},
 {"fraction length",func(e *Evidence){e.TotalCost="0.000042"},false},
 {"large exact",func(e *Evidence){m:=&e.Windows[1].Estimate.Models[0];m.InputCost="9007199254740993.000000000000";m.OutputCost="0.000000000001";m.TotalCost="9007199254740993.000000000001";e.Windows[1].Estimate.TotalCost=m.TotalCost;e.TotalCost=m.TotalCost},true},
 } {t.Run(tc.name,func(t *testing.T){e,from,to:=fixture();tc.mutate(&e);err:=ValidateEvidence(e,"tenant-a","project-a",from,to);if (err==nil)!=tc.valid{t.Fatalf("err=%v valid=%v",err,tc.valid)}})}
}
