package ingestapi

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/costconsumer"
)

func assertConsumerFailure(t *testing.T,ctx context.Context,c *costconsumer.Client,from,to time.Time,want error) {
	t.Helper()
	got,err:=c.Query(ctx,from,to)
	if err!=want||!reflect.DeepEqual(got,costconsumer.Evidence{}) {
		t.Fatalf("consumer error=%v want=%v or nonempty evidence",err,want)
	}
}

func assertConsumerCost(t *testing.T,ctx context.Context,c *costconsumer.Client,from,to time.Time,ids []int64,fingerprints []string) {
	t.Helper()
	got,err:=c.Query(ctx,from,to)
	if err!=nil||got.TotalCost!="0.000042000000"||got.Currency!="USD"||got.PriceSource!="published_catalog"||!got.From.Equal(from)||!got.To.Equal(to)||len(got.Windows)!=2 {
		t.Fatal("consumer exact evidence mismatch")
	}
	for i,w:=range got.Windows {
		start:=from.Add(time.Duration(i)*time.Hour)
		if w.PublicationID!=ids[i]||w.Estimate.PriceFingerprint!=fingerprints[i]||!w.From.Equal(start)||!w.To.Equal(start.Add(time.Hour)) {
			t.Fatal("consumer lost tariff publication evidence")
		}
	}
	first,second:=got.Windows[0].Estimate,got.Windows[1].Estimate
	if first.PriceVersion!="v1"||first.TotalCost!="0.000000000000"||first.Models==nil||len(first.Models)!=0||second.PriceVersion!="v2"||second.TotalCost!="0.000042000000"||len(second.Models)!=1 {
		t.Fatal("consumer lost exact window costs")
	}
	m:=second.Models[0]
	if m.Model!="model-a"||m.InputCost!="0.000030000000"||m.OutputCost!="0.000012000000"||m.TotalCost!="0.000042000000" {
		t.Fatal("consumer lost exact model costs")
	}
}
