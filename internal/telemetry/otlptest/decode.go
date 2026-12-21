// Package otlptest decodes OTLP metric export requests for tests: it is a
// receiver that the tests of the exporter send to. It reads only the fields
// that vmtier writes. The release binary does not link it.
package otlptest

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/VictoriaMetrics/easyproto"
)

// Request is a decoded ExportMetricsServiceRequest with one resource and one
// scope, as vmtier writes it.
type Request struct {
	Resource     []Attribute
	ScopeName    string
	ScopeVersion string
	Metrics      []Metric
}

// Attribute is a key with a string value.
type Attribute struct{ Key, Value string }

// Metric is one decoded metric. Kind is gauge, sum or histogram.
type Metric struct {
	Name, Description, Unit string
	Kind                    string
	Temporality             int32
	Monotonic               bool
	Points                  []Point
}

// Point is a NumberDataPoint or a HistogramDataPoint.
type Point struct {
	Attributes   []Attribute
	Start, Time  uint64
	Value        float64
	HasValue     bool
	Count        uint64
	Sum          float64
	HasSum       bool
	BucketCounts []uint64
	Bounds       []float64
}

// Attr returns the value of key in attributes.
func Attr(attributes []Attribute, key string) (string, bool) {
	for _, a := range attributes {
		if a.Key == key {
			return a.Value, true
		}
	}
	return "", false
}

// ReadRequest reads and decodes the body of an OTLP/HTTP protobuf request,
// with or without gzip.
func ReadRequest(r *http.Request) (*Request, error) {
	if r.Header.Get("Content-Type") != "application/x-protobuf" {
		return nil, fmt.Errorf("Content-Type %q", r.Header.Get("Content-Type"))
	}
	var body io.Reader = r.Body
	switch r.Header.Get("Content-Encoding") {
	case "":
	case "gzip":
		z, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer z.Close()
		body = z
	default:
		return nil, fmt.Errorf("Content-Encoding %q", r.Header.Get("Content-Encoding"))
	}
	data, err := io.ReadAll(io.LimitReader(body, 64<<20))
	if err != nil {
		return nil, err
	}
	return Decode(data)
}

// fields calls fn for each field of the message in src.
func fields(src []byte, fn func(fc *easyproto.FieldContext) error) error {
	var fc easyproto.FieldContext
	var err error
	for len(src) > 0 {
		if src, err = fc.NextField(src); err != nil {
			return err
		}
		if err := fn(&fc); err != nil {
			return err
		}
	}
	return nil
}

func message(fc *easyproto.FieldContext) ([]byte, error) {
	data, ok := fc.MessageData()
	if !ok {
		return nil, fmt.Errorf("field %d is not a message", fc.FieldNum)
	}
	return data, nil
}

// Decode decodes an ExportMetricsServiceRequest.
func Decode(src []byte) (*Request, error) {
	out := &Request{}
	resources := 0
	err := fields(src, func(fc *easyproto.FieldContext) error {
		if fc.FieldNum != 1 { // resource_metrics
			return fmt.Errorf("request field %d", fc.FieldNum)
		}
		resources++
		data, err := message(fc)
		if err != nil {
			return err
		}
		return decodeResourceMetrics(data, out)
	})
	if err != nil {
		return nil, err
	}
	if resources != 1 {
		return nil, fmt.Errorf("%d resource_metrics", resources)
	}
	return out, nil
}

func decodeResourceMetrics(src []byte, out *Request) error {
	scopes := 0
	err := fields(src, func(fc *easyproto.FieldContext) error {
		data, err := message(fc)
		if err != nil {
			return err
		}
		switch fc.FieldNum {
		case 1: // resource
			return fields(data, func(fc *easyproto.FieldContext) error {
				if fc.FieldNum != 1 { // attributes
					return fmt.Errorf("resource field %d", fc.FieldNum)
				}
				a, err := decodeAttribute(fc)
				out.Resource = append(out.Resource, a)
				return err
			})
		case 2: // scope_metrics
			scopes++
			return decodeScopeMetrics(data, out)
		}
		return fmt.Errorf("resource_metrics field %d", fc.FieldNum)
	})
	if err == nil && scopes != 1 {
		err = fmt.Errorf("%d scope_metrics", scopes)
	}
	return err
}

func decodeScopeMetrics(src []byte, out *Request) error {
	return fields(src, func(fc *easyproto.FieldContext) error {
		data, err := message(fc)
		if err != nil {
			return err
		}
		switch fc.FieldNum {
		case 1: // scope
			return fields(data, func(fc *easyproto.FieldContext) error {
				s, ok := fc.String()
				if !ok {
					return errors.New("scope field is not a string")
				}
				switch fc.FieldNum {
				case 1:
					out.ScopeName = s
				case 2:
					out.ScopeVersion = s
				default:
					return fmt.Errorf("scope field %d", fc.FieldNum)
				}
				return nil
			})
		case 2: // metrics
			m, err := decodeMetric(data)
			out.Metrics = append(out.Metrics, m)
			return err
		}
		return fmt.Errorf("scope_metrics field %d", fc.FieldNum)
	})
}

func decodeMetric(src []byte) (Metric, error) {
	var m Metric
	err := fields(src, func(fc *easyproto.FieldContext) error {
		switch fc.FieldNum {
		case 1, 2, 3:
			s, ok := fc.String()
			if !ok {
				return errors.New("metric text field is not a string")
			}
			switch fc.FieldNum {
			case 1:
				m.Name = s
			case 2:
				m.Description = s
			default:
				m.Unit = s
			}
			return nil
		case 5, 7, 9: // gauge, sum, histogram
			if m.Kind != "" {
				return fmt.Errorf("metric %s has two data fields", m.Name)
			}
			m.Kind = map[uint32]string{5: "gauge", 7: "sum", 9: "histogram"}[fc.FieldNum]
			data, err := message(fc)
			if err != nil {
				return err
			}
			return decodeData(data, &m)
		}
		return fmt.Errorf("metric field %d", fc.FieldNum)
	})
	return m, err
}

func decodeData(src []byte, m *Metric) error {
	return fields(src, func(fc *easyproto.FieldContext) error {
		switch fc.FieldNum {
		case 1: // data_points
			data, err := message(fc)
			if err != nil {
				return err
			}
			p, err := decodePoint(data, m.Kind == "histogram")
			m.Points = append(m.Points, p)
			return err
		case 2: // aggregation_temporality
			v, ok := fc.Int32()
			if !ok {
				return errors.New("temporality is not a varint")
			}
			m.Temporality = v
			return nil
		case 3: // is_monotonic
			v, ok := fc.Bool()
			if !ok || m.Kind != "sum" {
				return errors.New("is_monotonic outside a sum")
			}
			m.Monotonic = v
			return nil
		}
		return fmt.Errorf("data field %d", fc.FieldNum)
	})
}

func decodePoint(src []byte, histogram bool) (Point, error) {
	var p Point
	err := fields(src, func(fc *easyproto.FieldContext) error {
		var ok bool
		switch {
		case fc.FieldNum == 2:
			p.Start, ok = fc.Fixed64()
		case fc.FieldNum == 3:
			p.Time, ok = fc.Fixed64()
		case !histogram && fc.FieldNum == 4:
			p.Value, ok = fc.Double()
			p.HasValue = true
		case !histogram && fc.FieldNum == 7, histogram && fc.FieldNum == 9:
			var a Attribute
			a, err := decodeAttribute(fc)
			p.Attributes = append(p.Attributes, a)
			return err
		case histogram && fc.FieldNum == 4:
			p.Count, ok = fc.Fixed64()
		case histogram && fc.FieldNum == 5:
			p.Sum, ok = fc.Double()
			p.HasSum = true
		case histogram && fc.FieldNum == 6:
			p.BucketCounts, ok = fc.UnpackFixed64s(p.BucketCounts)
		case histogram && fc.FieldNum == 7:
			p.Bounds, ok = fc.UnpackDoubles(p.Bounds)
		default:
			return fmt.Errorf("data point field %d", fc.FieldNum)
		}
		if !ok {
			return fmt.Errorf("data point field %d has the wrong wire type", fc.FieldNum)
		}
		return nil
	})
	return p, err
}

func decodeAttribute(fc *easyproto.FieldContext) (Attribute, error) {
	data, err := message(fc)
	if err != nil {
		return Attribute{}, err
	}
	var a Attribute
	err = fields(data, func(fc *easyproto.FieldContext) error {
		switch fc.FieldNum {
		case 1:
			s, ok := fc.String()
			if !ok {
				return errors.New("attribute key is not a string")
			}
			a.Key = s
			return nil
		case 2:
			value, err := message(fc)
			if err != nil {
				return err
			}
			return fields(value, func(fc *easyproto.FieldContext) error {
				s, ok := fc.String()
				if fc.FieldNum != 1 || !ok {
					return fmt.Errorf("attribute %s is not a string", a.Key)
				}
				a.Value = s
				return nil
			})
		}
		return fmt.Errorf("attribute field %d", fc.FieldNum)
	})
	return a, err
}
