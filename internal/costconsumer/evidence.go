// Package costconsumer validates read-only published cost evidence. It is not
// a tariff authority and does not calculate charges from usage or rates.
package costconsumer

import (
 "errors"
 "math/big"
 "strings"
 "time"
)

type Evidence struct {
 TenantID string `json:"tenant_id"`
 ProjectID string `json:"project_id"`
 PriceSource string `json:"price_source"`
 Currency string `json:"currency"`
 TotalCost string `json:"total_cost"`
 From time.Time `json:"from"`
 To time.Time `json:"to"`
 Windows []Window `json:"windows"`
}
type Window struct {
 PublicationID int64 `json:"publication_id"`
 From time.Time `json:"from"`
 To time.Time `json:"to"`
 Estimate Estimate `json:"estimate"`
}
type Estimate struct {
 Currency string `json:"currency"`
 PriceVersion string `json:"price_version"`
 PriceFingerprint string `json:"price_fingerprint"`
 TotalCost string `json:"total_cost"`
 Models []Model `json:"models"`
}
type Model struct {
 Model string `json:"model"`
 InputCost string `json:"input_cost"`
 OutputCost string `json:"output_cost"`
 TotalCost string `json:"total_cost"`
}

const (
 maxQueryWindow = 31*24*time.Hour
 maxEvidenceWindows = 128
 maxEvidenceModels = 100
)

var ErrInvalidEvidence = errors.New("invalid published cost evidence")

// ValidateEvidence checks an already decoded response against trusted scope
// and requested window. It verifies internal arithmetic, not authenticity
// or rate correctness. Strict wire decoding and transport remain separate.
func ValidateEvidence(e Evidence,tenant,project string,from,to time.Time) error {
 if !validScope(tenant,project)||e.TenantID!=tenant||e.ProjectID!=project||e.PriceSource!="published_catalog"||e.Currency!="USD"||!validWindow(from,to)||!validInstant(e.From)||!validInstant(e.To)||!e.From.Equal(from)||!e.To.Equal(to)||len(e.Windows)==0||len(e.Windows)>maxEvidenceWindows {return ErrInvalidEvidence}
 cursor:=from
 total:=new(big.Int)
 publications:=make(map[int64]bool,len(e.Windows))
 versions:=make(map[string]string,len(e.Windows))
 for _,w:=range e.Windows {
  s:=w.Estimate
  if w.PublicationID<=0||publications[w.PublicationID]||!validInstant(w.From)||!validInstant(w.To)||!w.From.Equal(cursor)||!w.From.Before(w.To)||w.To.After(to)||s.Currency!="USD"||strings.TrimSpace(s.PriceVersion)==""||len(s.PriceVersion)>128||!validFingerprint(s.PriceFingerprint)||s.Models==nil||len(s.Models)>maxEvidenceModels {return ErrInvalidEvidence}
  if previous,ok:=versions[s.PriceVersion];ok&&previous!=s.PriceFingerprint{return ErrInvalidEvidence}
  publications[w.PublicationID]=true
  versions[s.PriceVersion]=s.PriceFingerprint
  cursor=w.To
  windowTotal:=new(big.Int)
  models:=make(map[string]bool,len(s.Models))
  for _,m:=range s.Models {
   if m.Model==""||len(m.Model)>512||strings.TrimSpace(m.Model)!=m.Model||models[m.Model] {return ErrInvalidEvidence}
   models[m.Model]=true
   input,output,reported:=amount(m.InputCost),amount(m.OutputCost),amount(m.TotalCost)
   if input==nil||output==nil||reported==nil||new(big.Int).Add(input,output).Cmp(reported)!=0{return ErrInvalidEvidence}
   windowTotal.Add(windowTotal,reported)
  }
  reported:=amount(s.TotalCost)
  if reported==nil||windowTotal.Cmp(reported)!=0{return ErrInvalidEvidence}
  total.Add(total,reported)
 }
 reported:=amount(e.TotalCost)
 if !cursor.Equal(to)||reported==nil||total.Cmp(reported)!=0{return ErrInvalidEvidence}
 return nil
}

// Use the same scope and time-window constraints in transport and validation.
func validScope(tenant,project string) bool {
 return strings.TrimSpace(tenant)!=""&&strings.TrimSpace(project)!=""
}
func validWindow(from,to time.Time) bool {
 return validInstant(from)&&validInstant(to)&&from.Before(to)&&to.Sub(from)<=maxQueryWindow
}
func validInstant(t time.Time) bool {
 t=t.UTC()
 return !t.IsZero()&&t.Year()>=1&&t.Year()<=9999&&t.Nanosecond()%1000==0
}
func validFingerprint(s string) bool {
 if len(s)!=71||!strings.HasPrefix(s,"sha256:"){return false}
 for _,c:=range s[7:] {if !(c>='0'&&c<='9'||c>='a'&&c<='f'){return false}}
 return true
}
// Amounts are nonnegative canonical decimal dollars with exactly 12
// fractional digits. Bound whole digits before allocating a big integer.
func amount(s string) *big.Int {
 whole,fraction,ok:=strings.Cut(s,".")
 if !ok||len(whole)==0||len(whole)>64||len(fraction)!=12||len(whole)>1&&whole[0]=='0'{return nil}
 digits:=whole+fraction
 for _,c:=range digits {if c<'0'||c>'9'{return nil}}
 n,ok:=new(big.Int).SetString(digits,10)
 if !ok{return nil}
 return n
}
