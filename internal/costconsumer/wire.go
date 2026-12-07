package costconsumer

import (
 "bytes"
 "encoding/json"
 "io"
 "time"
 "unicode/utf8"
)

const MaxEvidenceBytes = 1 << 20

type wireKind uint8
const (
 wireString wireKind = iota
 wireTime
 wireID
 wireEvidence
 wireWindow
 wireEstimate
 wireModel
 wireWindows
 wireModels
)

var wireFields = map[wireKind]map[string]wireKind{
 wireEvidence:{"tenant_id":wireString,"project_id":wireString,"price_source":wireString,"currency":wireString,"total_cost":wireString,"from":wireTime,"to":wireTime,"windows":wireWindows},
 wireWindow:{"publication_id":wireID,"from":wireTime,"to":wireTime,"estimate":wireEstimate},
 wireEstimate:{"currency":wireString,"price_version":wireString,"price_fingerprint":wireString,"total_cost":wireString,"models":wireModels},
 wireModel:{"model":wireString,"input_cost":wireString,"output_cost":wireString,"total_cost":wireString},
}

// DecodeEvidence checks the bounded wire representation before typed
// decoding, then reconciles the complete response against trusted scope.
// Canonical UTC timestamps match the producer's time.Time JSON output.
// No partial evidence or raw response detail is returned on failure.
func DecodeEvidence(raw []byte,tenant,project string,from,to time.Time)(Evidence,error) {
 if len(raw)==0||len(raw)>MaxEvidenceBytes||!utf8.Valid(raw)||!validUnicodeEscapes(raw){return Evidence{},ErrInvalidEvidence}
 d:=json.NewDecoder(bytes.NewReader(raw))
 d.UseNumber()
 if !readWire(d,wireEvidence){return Evidence{},ErrInvalidEvidence}
 if _,err:=d.Token();err!=io.EOF{return Evidence{},ErrInvalidEvidence}
 var e Evidence
 if json.Unmarshal(raw,&e)!=nil||ValidateEvidence(e,tenant,project,from,to)!=nil{return Evidence{},ErrInvalidEvidence}
 return e,nil
}

// The fixed schema bounds nesting and array cardinality before typed
// allocation. Decoded object names also catch escaped duplicate keys.
func readWire(d *json.Decoder,kind wireKind) bool {
 token,err:=d.Token()
 if err!=nil{return false}
 switch kind {
 case wireString:
  _,ok:=token.(string);return ok
 case wireTime:
  s,ok:=token.(string);if !ok{return false}
  t,err:=time.Parse(time.RFC3339Nano,s)
  return err==nil&&validInstant(t)&&t.UTC().Format(time.RFC3339Nano)==s
 case wireID:
  n,ok:=token.(json.Number);if !ok{return false}
  id,err:=n.Int64();return err==nil&&id>0
 case wireWindows,wireModels:
  if token!=json.Delim('['){return false}
  child,limit:=wireWindow,maxEvidenceWindows
  if kind==wireModels {child,limit=wireModel,maxEvidenceModels}
  count:=0
  for d.More(){count++;if count>limit||!readWire(d,child){return false}}
  end,err:=d.Token();return err==nil&&end==json.Delim(']')
 default:
  fields,ok:=wireFields[kind]
  if !ok||token!=json.Delim('{'){return false}
  seen:=make(map[string]bool,len(fields))
  for d.More(){
   key,err:=d.Token();name,ok:=key.(string)
   if err!=nil||!ok{return false}
   child,ok:=fields[name]
   if !ok||seen[name]{return false}
   seen[name]=true
   if !readWire(d,child){return false}
  }
  end,err:=d.Token();return err==nil&&end==json.Delim('}')&&len(seen)==len(fields)
 }
}
