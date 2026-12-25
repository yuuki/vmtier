package archive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
	// VM leaves out an absent metric name and writes a negative zero as 0.
	line = `{"metric":{"job":"a"},"values":[[1,"0"],[2,"0"]]}`
	size = rawResponseSize{limit: int64(len(line))}
	if err := size.add(map[string]string{"__name__": "", "job": "a"}, []pack.DecimalSample{{Timestamp: 1000, Value: -1, Scale: -400}, {Timestamp: 2000}}); err != nil {
		t.Fatal(err)
	}
}

// nativeBlock is one exported block of a series with a constant value.
type nativeBlock struct {
	name        string
	first, step int64
	rows        int
	scale       int16
}

// buildFrom runs buildVerifiedPacks on an export of blocks. It returns the
// numbers of emitted packs, exports and other source requests. The source
// refuses the request for its index statistics, so that no group is split.
func buildFrom(cfg Config, start, end int64, blocks []nativeBlock) (packs, exports, other int, err error) {
	body := encoding.MarshalInt64(nil, start)
	body = encoding.MarshalInt64(body, end-1)
	for _, b := range blocks {
		ts, values := make([]int64, b.rows), make([]int64, b.rows)
		for i := range ts {
			ts[i], values[i] = b.first+int64(i)*b.step, 1
		}
		var block storage.Block
		block.Init(&storage.TSID{}, ts, values, b.scale, 64)
		payload := block.MarshalPortable(nil)
		name := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": b.name}).MarshalNoAccountIDProjectID(nil)
		body = append(encoding.MarshalUint32(body, uint32(len(name))), name...)
		body = append(encoding.MarshalUint32(body, uint32(len(payload))), payload...)
	}
	cfg.HTTPClient = &http.Client{Transport: rawTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/status/tsdb") {
			return nil, errors.New("no index statistics")
		}
		if !strings.HasSuffix(r.URL.Path, "/export/native") {
			other++
			return nil, errors.New("unexpected request")
		}
		exports++
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body)), Header: http.Header{"Content-Type": {"VictoriaMetrics/native"}}}, nil
	})}
	_, err = buildVerifiedPacks(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, start, end, packSink{
		begin: func(bool) {},
		emit:  func(*pack.Index, []byte) error { packs++; return nil },
		keep:  func() error { return nil },
	})
	return packs, exports, other, err
}

// mixed is a series whose blocks have no common scale and alternate in time,
// so that it is not normalizable.
func mixed(name string, start int64) []nativeBlock {
	return []nativeBlock{{name, start, 2, 600, 0}, {name, start + 1, 2, 600, 40}}
}

// A value such as 1e300 is short in a block and 301 digits long in the raw
// response. Such a window fails before its first upload, and does not fall
// back to the exported form, whose verification needs the same response.
func TestWindowWithTooLargeRawResponseFailsBeforeAnUpload(t *testing.T) {
	const start, rows = int64(1_000_000), 8192
	const end = start + 55*rows
	for name, tc := range map[string]struct {
		blocks   int
		extra    []nativeBlock
		tooLarge bool
	}{
		"below the limit": {51, nil, false},
		"above the limit": {55, nil, true},
		"with a series before it that is not normalizable": {55, mixed("a", start), true},
		"with a series after it that is not normalizable":  {55, mixed("z", start), true},
	} {
		t.Run(name, func(t *testing.T) {
			blocks := tc.extra
			for b := range tc.blocks {
				blocks = append(blocks, nativeBlock{"wide", start + int64(b*rows), 1, rows, 300})
			}
			packs, exports, other, err := buildFrom(Config{MaxSamples: 5000000}, start, end, blocks)
			if errors.Is(err, errRawResponseTooLarge) != tc.tooLarge || exports != 1 {
				t.Fatalf("exports=%d: %v", exports, err)
			}
			if tc.tooLarge != (packs == 0 && other == 0) {
				t.Fatalf("packs=%d other=%d: %v", packs, other, err)
			}
		})
	}
}

// The exported form emits packs before it reaches its limits, which count the
// whole export. A window that exceeds them is not exported a second time.
func TestFallbackNeedsAnExportWithinTheLimitsOfTheExportedForm(t *testing.T) {
	const start, end = int64(1_000_000), int64(1_002_000)
	blocks := append(mixed("x", start), nativeBlock{"wide", start - 3000, 1, 4000, 0})
	for i := range 30 { // more than 700 bytes outside the window
		blocks = append(blocks, nativeBlock{"wide", start - 4000 - int64(i), 1, 1, 0})
	}
	for name, tc := range map[string]struct {
		cfg     Config
		exports int
	}{
		"within the limits": {Config{MaxSamples: 5230}, 2},
		"physical samples":  {Config{MaxSamples: 5229}, 1},
		"bytes":             {Config{MaxSamples: 5230, PackLimits: pack.Limits{MaxInputBytes: 700}}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			tc.cfg.PackLimits.MaxBlocks = 1
			packs, exports, _, err := buildFrom(tc.cfg, start, end, blocks)
			if exports != tc.exports || (packs > 0) != (tc.exports == 2) {
				t.Fatalf("packs=%d exports=%d: %v", packs, exports, err)
			}
			if tc.exports == 1 && !strings.Contains(err.Error(), "limits of the exported form") {
				t.Fatal(err)
			}
		})
	}
}

// The deadline of the attempt replaces the timeout of the client.
func TestAttemptDeadlineReplacesTheClientTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.(http.Flusher).Flush()
		time.Sleep(200 * time.Millisecond)
		_, _ = io.WriteString(w, "body")
	}))
	defer server.Close()
	cfg := Config{HTTPClient: &http.Client{Timeout: 50 * time.Millisecond}}
	read := func(ctx context.Context) error {
		resp, err := request(ctx, cfg, server.URL)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := read(ctx); err != nil {
		t.Fatal(err)
	}
	if err := read(context.Background()); err == nil {
		t.Fatal("a request without a deadline has no timeout")
	}
}

// The limits of an overlap count what is inside the interval, as for a
// window: VictoriaMetrics exports whole blocks also for a short interval.
func TestOverlapLimitsCountTheRowsInsideTheInterval(t *testing.T) {
	cfg := baseConfig("")
	server, want := overlapSource(t, cfg.StartMS, cfg.EndMS)
	cfg.Sources[0].URL = server.URL
	cfg.Retention = time.Since(time.UnixMilli(cfg.StartMS)).Truncate(time.Hour) + 24*time.Hour
	cfg.MaxSamples = 14 // of 15 exported rows
	var lines []string
	if err := cfg.ReadOverlap(context.Background(), "7:3", "hot-a", cfg.StartMS, cfg.EndMS, func(line string) error {
		lines = append(lines, line)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(lines) != len(want)+2 || lines[len(lines)-1] != "end 5" {
		t.Fatalf("records %q", lines)
	}
}
