package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOTLPMetricsAreOffWithoutTheSection(t *testing.T) {
	c := validCompactionConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.OTLPMetricsExport(); ok {
		t.Fatal("export is on without otlp_metrics")
	}
}

func TestOTLPMetricsDefaults(t *testing.T) {
	c := validCompactionConfig()
	c.OTLPMetrics = &OTLP{Endpoint: "https://collector.example:4318"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	e, ok := c.OTLPMetricsExport()
	if !ok || e.Endpoint != "https://collector.example:4318/v1/metrics" || e.Interval != time.Minute || e.Timeout != 10*time.Second || !e.Gzip {
		t.Fatalf("defaults %+v", e)
	}
	c.OTLPMetrics = &OTLP{Endpoint: "http://127.0.0.1:4318/otlp/v1/metrics", Interval: "5s", Compression: "none"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if e, _ = c.OTLPMetricsExport(); e.Endpoint != "http://127.0.0.1:4318/otlp/v1/metrics" || e.Timeout != 5*time.Second || e.Gzip {
		t.Fatalf("explicit path, short interval and no compression: %+v", e)
	}
	// Validate again without the section: the export turns off.
	c.OTLPMetrics = nil
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.OTLPMetricsExport(); ok {
		t.Fatal("export stayed on")
	}
}

func TestOTLPMetricsRejectsInvalidSettings(t *testing.T) {
	for name, o := range map[string]OTLP{
		"no endpoint":          {},
		"other scheme":         {Endpoint: "grpc://collector:4317"},
		"user information":     {Endpoint: "https://user:pass@collector:4318"},
		"query":                {Endpoint: "https://collector:4318/v1/metrics?api_key=x"},
		"fragment":             {Endpoint: "https://collector:4318/v1/metrics#x"},
		"no host":              {Endpoint: "https:///v1/metrics"},
		"short interval":       {Endpoint: "http://c:4318", Interval: "500ms"},
		"long interval":        {Endpoint: "http://c:4318", Interval: "25h"},
		"timeout over":         {Endpoint: "http://c:4318", Interval: "10s", Timeout: "11s"},
		"short timeout":        {Endpoint: "http://c:4318", Timeout: "50ms"},
		"compression":          {Endpoint: "http://c:4318", Compression: "zstd"},
		"reserved header":      {Endpoint: "http://c:4318", HeadersEnv: map[string]string{"content-type": "X"}},
		"user agent":           {Endpoint: "http://c:4318", HeadersEnv: map[string]string{"user-agent": "X"}},
		"port too large":       {Endpoint: "http://c:99999"},
		"port zero":            {Endpoint: "http://c:0"},
		"bad header":           {Endpoint: "http://c:4318", HeadersEnv: map[string]string{"Bad Header": "X"}},
		"duplicate header":     {Endpoint: "http://c:4318", HeadersEnv: map[string]string{"x-key": "A", "X-Key": "B"}},
		"bad variable":         {Endpoint: "http://c:4318", HeadersEnv: map[string]string{"Authorization": "1BAD"}},
		"key without cert":     {Endpoint: "https://c:4318", KeyFile: "/k.pem"},
		"TLS over http":        {Endpoint: "http://c:4318", CAFile: "/ca.pem"},
		"reserved attribute":   {Endpoint: "http://c:4318", ResourceAttributes: map[string]string{"service.version": "x"}},
		"bad attribute key":    {Endpoint: "http://c:4318", ResourceAttributes: map[string]string{"1x": "x"}},
		"empty attribute":      {Endpoint: "http://c:4318", ResourceAttributes: map[string]string{"team": ""}},
		"long attribute value": {Endpoint: "http://c:4318", ResourceAttributes: map[string]string{"team": strings.Repeat("x", 257)}},
	} {
		c := validCompactionConfig()
		c.OTLPMetrics = &o
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Header values come from the environment, and errors name the variable but
// never the value.
func TestOTLPHeadersComeFromTheEnvironment(t *testing.T) {
	c := validCompactionConfig()
	c.OTLPMetrics = &OTLP{Endpoint: "https://c:4318", HeadersEnv: map[string]string{"authorization": "VMTIER_TEST_OTLP_AUTH"}}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	e, _ := c.OTLPMetricsExport()
	t.Setenv("VMTIER_TEST_OTLP_AUTH", "")
	if _, err := e.Headers(); err == nil || !strings.Contains(err.Error(), "VMTIER_TEST_OTLP_AUTH") {
		t.Fatalf("unset variable: %v", err)
	}
	for _, value := range []string{"Bearer s3cret\nInjected: x", "Bearer s3cret\x01", "Bearer s3cret\x7f"} {
		t.Setenv("VMTIER_TEST_OTLP_AUTH", value)
		if _, err := e.Headers(); err == nil || strings.Contains(err.Error(), "s3cret") {
			t.Fatalf("control character in %q: %v", value, err)
		}
	}
	t.Setenv("VMTIER_TEST_OTLP_AUTH", "Bearer s3cret")
	h, err := e.Headers()
	if err != nil || h.Get("Authorization") != "Bearer s3cret" {
		t.Fatalf("headers %v, %v", h, err)
	}
}

// The configuration file has no key for a literal header value.
func TestOTLPConfigHasNoLiteralHeaders(t *testing.T) {
	c := validCompactionConfig()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc["otlp_metrics"] = map[string]any{"endpoint": "http://c:4318", "headers": map[string]string{"Authorization": "secret"}}
	raw, _ = json.Marshal(doc)
	file := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(file); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("literal headers: %v", err)
	}
}
