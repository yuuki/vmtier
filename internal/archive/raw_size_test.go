package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/pack"
)

// The expected line is what the pinned vmselect writes for one series.
func TestRawResponseSizeIsTheSizeOfTheSeriesLine(t *testing.T) {
	line := `{"metric":{"__name__":"m","job":"a"},"values":[[1700000000,"1"],[1700000000.5,"-0.25"],[1700000001.001,"NaN"],[1700000002,"+Inf"],[1700000003.01,"1000000000000000000000"],[1700000004,"0.000001"]]}`
	samples := []pack.DecimalSample{
		pack.DecimalSampleFromFloat(1700000000000, 1),
		pack.DecimalSampleFromFloat(1700000000500, -0.25),
		pack.DecimalSampleFromFloat(1700000001001, decimal.StaleNaN),
		pack.DecimalSampleFromFloat(1700000002000, math.Inf(1)),
		pack.DecimalSampleFromFloat(1700000003010, 1e21),
		pack.DecimalSampleFromFloat(1700000004000, 1e-6),
	}
	labels := map[string]string{"__name__": "m", "job": "a"}
	// The size may leave out separators, but must never exceed the line.
	size := rawResponseSize{limit: int64(len(line))}
	if err := size.add(labels, samples); err != nil {
		t.Fatal(err)
	}
	if missing := int64(len(line)) - size.bytes; missing < 0 || missing > 1 {
		t.Fatalf("size %d for a line of %d bytes", size.bytes, len(line))
	}
	if err := size.add(labels, samples); !errors.Is(err, errRawResponseTooLarge) {
		t.Fatalf("a second series passed the limit: %v", err)
	}
}

// A value such as 1e300 is short in a block and 301 digits long in the raw
// response. Such a window fails before its first upload, and does not fall
// back to the exported form, whose verification needs the same response.
func TestWindowWithTooLargeRawResponseFailsBeforeAnUpload(t *testing.T) {
	const start, blocks, rows = int64(1_000_000), 55, 8192
	const end = start + blocks*rows
	name := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": "wide"}).MarshalNoAccountIDProjectID(nil)
	body := encoding.MarshalInt64(nil, start)
	body = encoding.MarshalInt64(body, end-1)
	for b := range blocks {
		ts, values := make([]int64, rows), make([]int64, rows)
		for i := range ts {
			ts[i], values[i] = start+int64(b*rows+i), 1
		}
		var block storage.Block
		block.Init(&storage.TSID{}, ts, values, 300, 64)
		payload := block.MarshalPortable(nil)
		body = append(encoding.MarshalUint32(body, uint32(len(name))), name...)
		body = append(encoding.MarshalUint32(body, uint32(len(payload))), payload...)
	}
	exports, other := 0, 0
	cfg := Config{MaxSamples: 5000000, HTTPClient: &http.Client{Transport: rawTransport(func(r *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(r.URL.Path, "/export/native") {
			other++
			return nil, fmt.Errorf("unexpected request %s", r.URL.Path)
		}
		exports++
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body)), Header: http.Header{"Content-Type": {"VictoriaMetrics/native"}}}, nil
	})}}
	emitted := 0
	_, err := buildVerifiedPacks(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, start, end, func() func(*pack.Index, []byte) error {
		return func(*pack.Index, []byte) error { emitted++; return nil }
	})
	if !errors.Is(err, errRawResponseTooLarge) || emitted != 0 || exports != 1 || other != 0 {
		t.Fatalf("packs=%d exports=%d other=%d: %v", emitted, exports, other, err)
	}
}
