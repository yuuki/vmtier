package config

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// OTLP is the optional otlp_metrics section: vmtier serve pushes its own
// service metrics to an OTLP/HTTP receiver (ADR 0036). Without the section
// nothing is exported. Header values come only from environment variables,
// so that no secret is in the configuration file.
type OTLP struct {
	Endpoint           string            `json:"endpoint"`
	Interval           string            `json:"interval,omitempty"`
	Timeout            string            `json:"timeout,omitempty"`
	Compression        string            `json:"compression,omitempty"`
	HeadersEnv         map[string]string `json:"headers_env,omitempty"`
	CAFile             string            `json:"ca_file,omitempty"`
	CertFile           string            `json:"cert_file,omitempty"`
	KeyFile            string            `json:"key_file,omitempty"`
	ResourceAttributes map[string]string `json:"resource_attributes,omitempty"`
}

// OTLPExport is the validated otlp_metrics section.
type OTLPExport struct {
	Endpoint           string
	Interval, Timeout  time.Duration
	Gzip               bool
	HeadersEnv         map[string]string
	CAFile             string
	CertFile, KeyFile  string
	ResourceAttributes map[string]string
}

// Defaults and limits of the otlp_metrics section.
const (
	DefaultOTLPInterval = time.Minute
	DefaultOTLPTimeout  = 10 * time.Second
	maxOTLPHeaders      = 16
	maxOTLPAttributes   = 32
	maxOTLPAttribute    = 256
)

var (
	httpHeaderName = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]{1,128}$")
	attributeKey   = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,127}$`)
	// The exporter sets these headers itself, or net/http owns them.
	reservedOTLPHeaders = map[string]bool{"Content-Type": true, "Content-Encoding": true, "Content-Length": true, "Host": true, "Transfer-Encoding": true, "Connection": true, "Te": true, "Trailer": true, "Upgrade": true, "User-Agent": true}
	// vmtier sets these resource attributes from the build and the catalog.
	reservedOTLPAttributes = map[string]bool{"service.version": true, "vmtier.catalog.id": true}
)

func (c *Config) validateOTLP() error {
	c.otlp = OTLPExport{}
	o := c.OTLPMetrics
	if o == nil {
		return nil
	}
	endpoint, err := otlpEndpoint(o.Endpoint)
	if err != nil {
		return err
	}
	interval, err := otlpDuration("otlp_metrics.interval", o.Interval, DefaultOTLPInterval, time.Second, 24*time.Hour)
	if err != nil {
		return err
	}
	timeout, err := otlpDuration("otlp_metrics.timeout", o.Timeout, min(DefaultOTLPTimeout, interval), 100*time.Millisecond, interval)
	if err != nil {
		return err
	}
	gzip := true
	switch o.Compression {
	case "", "gzip":
	case "none":
		gzip = false
	default:
		return errors.New(`otlp_metrics.compression must be "gzip" or "none"`)
	}
	headers, err := otlpHeadersEnv(o.HeadersEnv)
	if err != nil {
		return err
	}
	if (o.CertFile == "") != (o.KeyFile == "") {
		return errors.New("otlp_metrics.cert_file and otlp_metrics.key_file must be set together")
	}
	if (o.CAFile != "" || o.CertFile != "") && !strings.HasPrefix(endpoint, "https://") {
		return errors.New("otlp_metrics.ca_file, cert_file and key_file require an https endpoint")
	}
	attributes, err := otlpAttributes(o.ResourceAttributes)
	if err != nil {
		return err
	}
	c.otlp = OTLPExport{Endpoint: endpoint, Interval: interval, Timeout: timeout, Gzip: gzip, HeadersEnv: headers, CAFile: o.CAFile, CertFile: o.CertFile, KeyFile: o.KeyFile, ResourceAttributes: attributes}
	return nil
}

// otlpHeadersEnv checks the header names and the variable names, and returns
// them with canonical header names.
func otlpHeadersEnv(raw map[string]string) (map[string]string, error) {
	if len(raw) > maxOTLPHeaders {
		return nil, fmt.Errorf("otlp_metrics.headers_env allows at most %d headers", maxOTLPHeaders)
	}
	headers := make(map[string]string, len(raw))
	for name, env := range raw {
		canonical := http.CanonicalHeaderKey(name)
		if !httpHeaderName.MatchString(name) || reservedOTLPHeaders[canonical] {
			return nil, fmt.Errorf("otlp_metrics.headers_env has an invalid or reserved header name %q", name)
		}
		if _, ok := headers[canonical]; ok {
			return nil, fmt.Errorf("otlp_metrics.headers_env names header %q twice", canonical)
		}
		if !environmentName.MatchString(env) {
			return nil, fmt.Errorf("otlp_metrics.headers_env[%q] must name an environment variable", name)
		}
		headers[canonical] = env
	}
	return headers, nil
}

func otlpAttributes(raw map[string]string) (map[string]string, error) {
	if len(raw) > maxOTLPAttributes {
		return nil, fmt.Errorf("otlp_metrics.resource_attributes allows at most %d attributes", maxOTLPAttributes)
	}
	attributes := make(map[string]string, len(raw))
	for key, value := range raw {
		if !attributeKey.MatchString(key) || reservedOTLPAttributes[key] {
			return nil, fmt.Errorf("otlp_metrics.resource_attributes has an invalid or reserved key %q", key)
		}
		if value == "" || len(value) > maxOTLPAttribute {
			return nil, fmt.Errorf("otlp_metrics.resource_attributes[%q] must have 1..%d bytes", key, maxOTLPAttribute)
		}
		attributes[key] = value
	}
	return attributes, nil
}

// otlpEndpoint checks the receiver URL. It refuses user information, a query
// and a fragment, so that the configuration file holds no credential, and it
// uses /v1/metrics when the URL has no path.
func otlpEndpoint(raw string) (string, error) {
	const message = "otlp_metrics.endpoint must be an http or https URL without user information, query or fragment"
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") || u.Opaque != "" {
		return "", errors.New(message)
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
			return "", errors.New("otlp_metrics.endpoint must have a port between 1 and 65535")
		}
	}
	if u.Path == "" || u.Path == "/" {
		u.Path, u.RawPath = "/v1/metrics", ""
	}
	return u.String(), nil
}

func otlpDuration(field, raw string, def, minimum, maximum time.Duration) (time.Duration, error) {
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d%time.Millisecond != 0 || d < minimum || d > maximum {
		return 0, fmt.Errorf("%s must be whole milliseconds between %s and %s", field, minimum, maximum)
	}
	return d, nil
}

// OTLPMetricsExport returns the validated export settings; ok is false when
// the configuration has no otlp_metrics section.
func (c *Config) OTLPMetricsExport() (OTLPExport, bool) {
	return c.otlp, c.otlp.Endpoint != ""
}

// Headers reads the header values from their environment variables. An error
// names the variable, never its value.
func (e OTLPExport) Headers() (http.Header, error) {
	out := make(http.Header, len(e.HeadersEnv))
	for name, env := range e.HeadersEnv {
		value := os.Getenv(env)
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("OTLP header %s: environment variable %s is unset or empty", name, env)
		}
		if strings.ContainsFunc(value, func(r rune) bool { return r < ' ' && r != '\t' || r == 0x7f }) {
			return nil, fmt.Errorf("OTLP header %s: environment variable %s holds a line break or another control character", name, env)
		}
		out.Set(name, value)
	}
	return out, nil
}
