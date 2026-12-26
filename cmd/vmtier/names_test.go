package main

import (
	"testing"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// verify refuses a pack whose recorded names are not those of its index.
func TestVerifyComparesRecordedNames(t *testing.T) {
	blobs, err := objectstore.NewLocal(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	const hour = 3600000
	tenant, labels := pack.Tenant{AccountID: 1, ProjectID: 2}, map[string]string{"__name__": "b"}
	w := catalog.Window{Tenant: tenant.String(), Start: hour, End: 2 * hour}
	series := []pack.CompactedSeries{{Labels: labels, NativeName: pack.MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil), Samples: []pack.DecimalSample{pack.DecimalSampleFromFloat(hour, 1)}}}
	_, err = pack.BuildCompactedPacks(tenant, w.Start, w.End, series, pack.DefaultLimits(), 1, func(idx *pack.Index, data []byte) error {
		index, err := pack.MarshalIndex(idx, pack.DefaultLimits())
		if err != nil {
			return err
		}
		ref := catalog.PackRef{DataKey: "p.pack", IndexKey: "p.json", DataSHA256: idx.SHA256, IndexSHA256: pack.Sum(index), DataBytes: idx.Size, IndexBytes: int64(len(index)), Names: catalog.NamesOf(idx.Series)}
		if err := blobs.Put(t.Context(), ref.DataKey, data); err != nil {
			return err
		}
		if err := blobs.Put(t.Context(), ref.IndexKey, index); err != nil {
			return err
		}
		if err := verifyCatalogPack(t.Context(), blobs, w, ref); err != nil {
			t.Errorf("%+v: %v", ref.Names, err)
		}
		ref.Names.Min = "a"
		if err := verifyCatalogPack(t.Context(), blobs, w, ref); err == nil {
			t.Errorf("%+v accepted", ref.Names)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
