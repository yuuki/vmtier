package telemetry

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/VictoriaMetrics/easyproto"
)

// Metric kinds of the text format that the OTLP mapping knows.
const (
	KindCounter   = "counter"
	KindGauge     = "gauge"
	KindHistogram = "histogram"
)

// Family is the metadata of one metric name: its kind and one line of help.
type Family struct{ Kind, Help string }

// Resource describes the process that exports: the resource attributes in
// their order and the instrumentation scope.
type Resource struct {
	Attributes   [][2]string
	ScopeName    string
	ScopeVersion string
}

// Field numbers of opentelemetry-proto v1 (collector/metrics/v1,
// metrics/v1, resource/v1 and common/v1).
const (
	fieldRequestResourceMetrics = 1 // ExportMetricsServiceRequest.resource_metrics

	fieldResourceMetricsResource = 1 // ResourceMetrics.resource
	fieldResourceMetricsScope    = 2 // ResourceMetrics.scope_metrics
	fieldResourceAttributes      = 1 // Resource.attributes

	fieldScopeMetricsScope   = 1 // ScopeMetrics.scope
	fieldScopeMetricsMetrics = 2 // ScopeMetrics.metrics
	fieldScopeName           = 1 // InstrumentationScope.name
	fieldScopeVersion        = 2 // InstrumentationScope.version

	fieldMetricName        = 1 // Metric.name
	fieldMetricDescription = 2 // Metric.description
	fieldMetricUnit        = 3 // Metric.unit
	fieldMetricGauge       = 5 // Metric.gauge
	fieldMetricSum         = 7 // Metric.sum
	fieldMetricHistogram   = 9 // Metric.histogram

	fieldDataPoints  = 1 // Gauge, Sum and Histogram .data_points
	fieldTemporality = 2 // Sum and Histogram .aggregation_temporality
	fieldMonotonic   = 3 // Sum.is_monotonic

	fieldPointStart      = 2 // NumberDataPoint and HistogramDataPoint .start_time_unix_nano
	fieldPointTime       = 3 // NumberDataPoint and HistogramDataPoint .time_unix_nano
	fieldNumberAsDouble  = 4 // NumberDataPoint.as_double
	fieldNumberAttrs     = 7 // NumberDataPoint.attributes
	fieldHistogramCount  = 4 // HistogramDataPoint.count
	fieldHistogramSum    = 5 // HistogramDataPoint.sum
	fieldHistogramCounts = 6 // HistogramDataPoint.bucket_counts
	fieldHistogramBounds = 7 // HistogramDataPoint.explicit_bounds
	fieldHistogramAttrs  = 9 // HistogramDataPoint.attributes

	fieldKeyValueKey   = 1 // KeyValue.key
	fieldKeyValueValue = 2 // KeyValue.value
	fieldAnyString     = 1 // AnyValue.string_value

	fieldResponsePartial  = 1 // ExportMetricsServiceResponse.partial_success
	fieldPartialRejected  = 1 // ExportMetricsPartialSuccess.rejected_data_points
	fieldPartialErrorText = 2 // ExportMetricsPartialSuccess.error_message

	temporalityCumulative = 2 // AGGREGATION_TEMPORALITY_CUMULATIVE
)

var marshalers easyproto.MarshalerPool

type label struct{ name, value string }

type sample struct {
	name   string
	labels []label
	value  float64
}

type histogramSeries struct {
	labels  []label
	bounds  []float64
	buckets []float64 // cumulative, for bounds and then +Inf
	sum     float64
	count   float64
	hasInf  bool
}

type family struct {
	name    string
	meta    Family
	samples []sample
	series  []*histogramSeries
	byKey   map[string]*histogramSeries
}

// EncodeMetrics maps sample lines of the Prometheus text format (lines that
// start with # are skipped) to an OTLP ExportMetricsServiceRequest and appends
// it to dst. lookup returns the metric name that a sample belongs to and its
// metadata; a name with an unknown kind is a gauge. Counters and histograms
// are cumulative from start; every data point has the time now. It returns the
// message and the number of data points.
func EncodeMetrics(dst, text []byte, lookup func(sample string) (string, Family), res Resource, start, now time.Time) ([]byte, int, error) {
	families, err := groupFamilies(text, lookup)
	if err != nil {
		return dst, 0, err
	}
	m := marshalers.Get()
	defer marshalers.Put(m)
	rm := m.MessageMarshaler().AppendMessage(fieldRequestResourceMetrics)
	resource := rm.AppendMessage(fieldResourceMetricsResource)
	for _, kv := range res.Attributes {
		appendAttribute(resource, fieldResourceAttributes, kv[0], kv[1])
	}
	sm := rm.AppendMessage(fieldResourceMetricsScope)
	scope := sm.AppendMessage(fieldScopeMetricsScope)
	scope.AppendString(fieldScopeName, res.ScopeName)
	if res.ScopeVersion != "" {
		scope.AppendString(fieldScopeVersion, res.ScopeVersion)
	}
	startNanos, nowNanos := unixNanos(start), unixNanos(now)
	points := 0
	for _, f := range families {
		metric := sm.AppendMessage(fieldScopeMetricsMetrics)
		metric.AppendString(fieldMetricName, f.name)
		if f.meta.Help != "" {
			metric.AppendString(fieldMetricDescription, f.meta.Help)
		}
		if unit := metricUnit(f.name); unit != "" {
			metric.AppendString(fieldMetricUnit, unit)
		}
		switch f.meta.Kind {
		case KindHistogram:
			h := metric.AppendMessage(fieldMetricHistogram)
			for _, s := range f.series {
				appendHistogramPoint(h.AppendMessage(fieldDataPoints), s, startNanos, nowNanos)
			}
			h.AppendInt32(fieldTemporality, temporalityCumulative)
			points += len(f.series)
		case KindCounter:
			sum := metric.AppendMessage(fieldMetricSum)
			for _, s := range f.samples {
				appendNumberPoint(sum.AppendMessage(fieldDataPoints), s, startNanos, nowNanos)
			}
			sum.AppendInt32(fieldTemporality, temporalityCumulative)
			sum.AppendBool(fieldMonotonic, true)
			points += len(f.samples)
		default:
			gauge := metric.AppendMessage(fieldMetricGauge)
			for _, s := range f.samples {
				appendNumberPoint(gauge.AppendMessage(fieldDataPoints), s, 0, nowNanos)
			}
			points += len(f.samples)
		}
	}
	return m.Marshal(dst), points, nil
}

func unixNanos(t time.Time) uint64 {
	if t.IsZero() || t.UnixNano() < 0 {
		return 0
	}
	return uint64(t.UnixNano())
}

func appendAttribute(mm *easyproto.MessageMarshaler, field uint32, key, value string) {
	kv := mm.AppendMessage(field)
	kv.AppendString(fieldKeyValueKey, key)
	kv.AppendMessage(fieldKeyValueValue).AppendString(fieldAnyString, value)
}

func appendNumberPoint(mm *easyproto.MessageMarshaler, s sample, start, now uint64) {
	if start != 0 {
		mm.AppendFixed64(fieldPointStart, start)
	}
	mm.AppendFixed64(fieldPointTime, now)
	mm.AppendDouble(fieldNumberAsDouble, s.value)
	for _, l := range s.labels {
		appendAttribute(mm, fieldNumberAttrs, l.name, l.value)
	}
}

func appendHistogramPoint(mm *easyproto.MessageMarshaler, s *histogramSeries, start, now uint64) {
	if start != 0 {
		mm.AppendFixed64(fieldPointStart, start)
	}
	mm.AppendFixed64(fieldPointTime, now)
	count := s.count
	if s.hasInf && len(s.buckets) > 0 {
		count = s.buckets[len(s.buckets)-1]
	}
	mm.AppendFixed64(fieldHistogramCount, toCount(count))
	mm.AppendDouble(fieldHistogramSum, s.sum)
	// OTLP counts each bucket once; the text format counts cumulatively.
	counts := make([]uint64, 0, len(s.bounds)+1)
	previous := 0.0
	for _, cumulative := range s.buckets[:len(s.bounds)] {
		counts = append(counts, toCount(cumulative-previous))
		previous = max(previous, cumulative)
	}
	counts = append(counts, toCount(count-previous))
	mm.AppendFixed64s(fieldHistogramCounts, counts)
	if len(s.bounds) > 0 {
		mm.AppendDoubles(fieldHistogramBounds, s.bounds)
	}
	for _, l := range s.labels {
		appendAttribute(mm, fieldHistogramAttrs, l.name, l.value)
	}
}

func toCount(v float64) uint64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if v >= math.MaxUint64 {
		return math.MaxUint64
	}
	return uint64(v)
}

// metricUnit is the UCUM unit that the name of a metric states. A receiver
// that writes Prometheus names adds the word of the unit (seconds, bytes) when
// the name lacks it. A name in _ms therefore gets no unit: "ms" would rename
// x_ms to x_ms_milliseconds.
func metricUnit(name string) string {
	base := strings.TrimSuffix(name, "_total")
	switch {
	case strings.HasSuffix(base, "_seconds"):
		return "s"
	case strings.HasSuffix(base, "_bytes"):
		return "By"
	}
	return ""
}

func groupFamilies(text []byte, lookup func(string) (string, Family)) ([]*family, error) {
	var order []*family
	byName := make(map[string]*family)
	scanner := bufio.NewScanner(bytes.NewReader(text))
	scanner.Buffer(make([]byte, 0, 64*1024), len(text)+1)
	for line := 1; scanner.Scan(); line++ {
		text := scanner.Text()
		if text == "" || text[0] == '#' {
			continue
		}
		s, err := parseSample(text)
		if err != nil {
			return nil, fmt.Errorf("sample line %d: %w", line, err)
		}
		name, meta := lookup(s.name)
		f, ok := byName[name]
		if !ok {
			f = &family{name: name, meta: meta, byKey: make(map[string]*histogramSeries)}
			byName[name] = f
			order = append(order, f)
		}
		if meta.Kind != KindHistogram {
			f.samples = append(f.samples, s)
			continue
		}
		if err := f.addHistogramSample(s); err != nil {
			return nil, fmt.Errorf("sample line %d: %w", line, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	for _, f := range order {
		for _, s := range f.series {
			if len(s.buckets) != len(s.bounds)+1 || !s.hasInf {
				return nil, fmt.Errorf("histogram %s has no +Inf bucket", f.name)
			}
		}
	}
	return order, nil
}

func (f *family) addHistogramSample(s sample) error {
	suffix := strings.TrimPrefix(s.name, f.name)
	le, labels := "", make([]label, 0, len(s.labels))
	for _, l := range s.labels {
		if l.name == "le" && suffix == "_bucket" {
			le = l.value
			continue
		}
		labels = append(labels, l)
	}
	var key strings.Builder
	for _, l := range labels {
		key.WriteString(strconv.Quote(l.name) + "=" + strconv.Quote(l.value) + ",")
	}
	series, ok := f.byKey[key.String()]
	if !ok {
		series = &histogramSeries{labels: labels}
		f.byKey[key.String()] = series
		f.series = append(f.series, series)
	}
	switch suffix {
	case "_bucket":
		if series.hasInf {
			return fmt.Errorf("histogram %s has a bucket after +Inf", f.name)
		}
		bound, err := strconv.ParseFloat(le, 64)
		if err != nil || math.IsNaN(bound) {
			return fmt.Errorf("histogram %s has a bucket without a valid le", f.name)
		}
		if math.IsInf(bound, 1) {
			series.hasInf = true
		} else {
			if n := len(series.bounds); n > 0 && bound <= series.bounds[n-1] {
				return fmt.Errorf("histogram %s has buckets out of order", f.name)
			}
			series.bounds = append(series.bounds, bound)
		}
		series.buckets = append(series.buckets, s.value)
	case "_sum":
		series.sum = s.value
	case "_count":
		series.count = s.value
	default:
		return fmt.Errorf("histogram %s has the sample %s", f.name, s.name)
	}
	return nil
}

// parseSample reads one sample line: a name, optional labels and a value.
// Label values may use the escapes of the text format or of Go's %q.
func parseSample(line string) (sample, error) {
	end := strings.IndexAny(line, "{ ")
	if end <= 0 {
		return sample{}, errors.New("no metric name")
	}
	s := sample{name: line[:end]}
	rest := line[end:]
	if rest[0] == '{' {
		rest = rest[1:]
		for {
			if strings.HasPrefix(rest, "}") {
				rest = rest[1:]
				break
			}
			eq := strings.Index(rest, `="`)
			if eq <= 0 {
				return sample{}, errors.New("malformed label")
			}
			name := rest[:eq]
			rest = rest[eq+1:]
			quoted, tail, err := cutQuoted(rest)
			if err != nil {
				return sample{}, err
			}
			value, err := strconv.Unquote(quoted)
			if err != nil {
				return sample{}, fmt.Errorf("label %s: %w", name, err)
			}
			s.labels = append(s.labels, label{name, value})
			rest = strings.TrimPrefix(tail, ",")
		}
	}
	fields := strings.Fields(rest)
	if len(fields) < 1 || len(fields) > 2 {
		return sample{}, errors.New("no value")
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return sample{}, fmt.Errorf("value: %w", err)
	}
	s.value = v
	return s, nil
}

// cutQuoted splits s after its leading double-quoted string.
func cutQuoted(s string) (quoted, rest string, err error) {
	if !strings.HasPrefix(s, `"`) {
		return "", "", errors.New("label value is not quoted")
	}
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return s[:i+1], s[i+1:], nil
		}
	}
	return "", "", errors.New("label value has no closing quote")
}
