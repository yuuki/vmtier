package telemetry

import (
	"math"
	"strings"
	"sync"
	"testing"
)

func TestHistogramWritesCumulativeBuckets(t *testing.T) {
	h := NewHistogram([]float64{0.5, 1})
	for _, v := range []float64{0.5, 0.75, 3, -1, math.NaN()} {
		h.Observe(v)
	}
	var out strings.Builder
	h.Write(&out, "x_seconds", `rpc="search"`)
	want := "x_seconds_bucket{rpc=\"search\",le=\"0.5\"} 3\n" +
		"x_seconds_bucket{rpc=\"search\",le=\"1\"} 4\n" +
		"x_seconds_bucket{rpc=\"search\",le=\"+Inf\"} 5\n" +
		"x_seconds_sum{rpc=\"search\"} 4.25\n" +
		"x_seconds_count{rpc=\"search\"} 5\n"
	if out.String() != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
	}
	out.Reset()
	NewHistogram([]float64{1}).Write(&out, "y", "")
	if out.String() != "y_bucket{le=\"1\"} 0\ny_bucket{le=\"+Inf\"} 0\ny_sum 0\ny_count 0\n" {
		t.Fatalf("empty histogram:\n%s", out.String())
	}
	var nilHistogram *Histogram
	nilHistogram.Observe(1)
}

func TestHistogramCountsConcurrentObservations(t *testing.T) {
	h := NewHistogram(QueryBuckets)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				h.Observe(0.25)
			}
		}()
	}
	wg.Wait()
	var out strings.Builder
	h.Write(&out, "q", "")
	if !strings.Contains(out.String(), "q_count 8000\n") || !strings.Contains(out.String(), "q_sum 2000\n") {
		t.Fatalf("concurrent observations lost:\n%s", out.String())
	}
}

func TestNewHistogramRejectsUnorderedBounds(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("unordered bounds were accepted")
		}
	}()
	NewHistogram([]float64{1, 1})
}
