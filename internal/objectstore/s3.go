package objectstore

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // G501: S3 Content-MD5 is a protocol upload-integrity header, not a security control.
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type S3Config struct {
	Endpoint       string
	Bucket         string
	Region         string
	Prefix         string
	MaxObjectBytes int64
	Timeout        time.Duration
	MaxAttempts    int
	// All three budget values must be set together; zero disables the budget.
	RequestsPerSecond     float64
	MaxConcurrentRequests int
	MaxQueuedRequests     int
	// MultipartThresholdBytes enables S3 multipart upload for objects at or
	// above this size; zero keeps single-PUT for all objects. MultipartPartBytes
	// selects the part size (default min(8 MiB, threshold)).
	MultipartThresholdBytes int64
	MultipartPartBytes      int64
}

// S3 uses ordinary PutObject (and opt-in multipart upload above a threshold),
// GetObject and single-range GetObject, plus DeleteObject and
// AbortMultipartUpload for cleanup. It does not send conditional headers or
// rely on ETags for checksums or CAS. Catalog publication is handled by a
// separate authority, never by this data-plane client.
type S3 struct {
	client             *s3.Client
	bucket, prefix     string
	max                int64
	multipartThreshold int64
	multipartPartBytes int64
	timeout            time.Duration
	stats              counters
	budget             *requestBudget
}

// Count HTTP attempts, including SDK retries, and bytes actually consumed by
// the HTTP transport/SDK. Error response bodies are included in download bytes.
type countedTransport struct {
	base  http.RoundTripper
	stats *counters
}
type countedBody struct {
	io.ReadCloser
	count *atomic.Uint64
}

func (b countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.count.Add(uint64(n))
	return n, err
}
func (t countedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	switch r.Method {
	case http.MethodGet:
		if r.Header.Get("Range") != "" {
			t.stats.ranges.Add(1)
		} else {
			t.stats.gets.Add(1)
		}
	case http.MethodPut:
		if q.Has("uploadId") {
			t.stats.mpParts.Add(1)
		} else {
			t.stats.puts.Add(1)
		}
	case http.MethodPost:
		if q.Has("uploads") {
			t.stats.mpCreates.Add(1)
		} else if q.Has("uploadId") {
			t.stats.mpCompletes.Add(1)
		}
	case http.MethodDelete:
		if q.Has("uploadId") {
			t.stats.mpAborts.Add(1)
		} else {
			t.stats.deletes.Add(1)
		}
	}
	if r.Body != nil {
		r.Body = countedBody{r.Body, &t.stats.uploaded}
	}
	resp, err := t.base.RoundTrip(r)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	t.stats.recordResponse(status, err)
	if resp != nil && resp.Body != nil {
		resp.Body = countedBody{resp.Body, &t.stats.downloaded}
	}
	return resp, err
}

func NewS3(c S3Config) (*S3, error) {
	budget, err := newRequestBudget(c.RequestsPerSecond, c.MaxConcurrentRequests, c.MaxQueuedRequests)
	if err != nil {
		return nil, err
	}
	c, err = normalizeS3Config(c)
	if err != nil {
		return nil, err
	}
	access, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	if access == "" || secret == "" {
		return nil, fmt.Errorf("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set")
	}
	store := &S3{
		bucket:             c.Bucket,
		prefix:             c.Prefix,
		max:                c.MaxObjectBytes,
		multipartThreshold: c.MultipartThresholdBytes,
		multipartPartBytes: c.MultipartPartBytes,
		timeout:            c.Timeout,
		budget:             budget,
	}
	var transport http.RoundTripper = countedTransport{http.DefaultTransport, &store.stats}
	if budget != nil {
		transport = budgetTransport{base: transport, budget: budget}
	}
	opts := s3.Options{
		Region:                     c.Region,
		Credentials:                credentials.NewStaticCredentialsProvider(access, secret, os.Getenv("AWS_SESSION_TOKEN")),
		HTTPClient:                 &http.Client{Timeout: c.Timeout, Transport: transport},
		RetryMaxAttempts:           c.MaxAttempts,
		UsePathStyle:               true,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	if c.Endpoint != "" {
		opts.BaseEndpoint = aws.String(c.Endpoint)
	}
	store.client = s3.New(opts)
	return store, nil
}

func normalizeS3Config(c S3Config) (S3Config, error) {
	if err := normalizeS3Limits(&c); err != nil {
		return c, err
	}
	if c.Region == "" {
		c.Region = "us-east-1"
	}
	if c.Bucket == "" || strings.ContainsAny(c.Bucket, "/\\\r\n") {
		return c, fmt.Errorf("invalid S3 bucket")
	}
	if c.Prefix != "" {
		c.Prefix = strings.TrimSuffix(c.Prefix, "/")
		if err := validKey(c.Prefix); err != nil {
			return c, fmt.Errorf("invalid S3 prefix: %w", err)
		}
		c.Prefix += "/"
	}
	if err := validateS3Endpoint(c.Endpoint); err != nil {
		return c, err
	}
	return c, nil
}

func normalizeS3Limits(c *S3Config) error {
	if c.MaxObjectBytes == 0 {
		c.MaxObjectBytes = DefaultMaxObjectBytes
	}
	if c.MaxObjectBytes < 1 || c.MaxObjectBytes > 1<<30 {
		return fmt.Errorf("max object bytes must be in [1,1GiB]")
	}
	if c.Timeout == 0 {
		c.Timeout = 30 * time.Second
	}
	if c.Timeout < 0 {
		return fmt.Errorf("timeout must be positive")
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 3
	}
	if c.MaxAttempts < 1 || c.MaxAttempts > 10 {
		return fmt.Errorf("max attempts must be in [1,10]")
	}
	return normalizeS3Multipart(c)
}

func normalizeS3Multipart(c *S3Config) error {
	if c.MultipartThresholdBytes == 0 {
		if c.MultipartPartBytes != 0 {
			return fmt.Errorf("multipart part bytes requires multipart threshold bytes")
		}
		return nil
	}
	if c.MultipartThresholdBytes < MinMultipartPartBytes || c.MultipartThresholdBytes > c.MaxObjectBytes {
		return fmt.Errorf("multipart threshold bytes must be in [%d,%d]", MinMultipartPartBytes, c.MaxObjectBytes)
	}
	if c.MultipartPartBytes == 0 {
		c.MultipartPartBytes = min(DefaultMultipartPartBytes, c.MultipartThresholdBytes)
	}
	maxPart := min(c.MultipartThresholdBytes, MaxMultipartPartBytes)
	if c.MultipartPartBytes < MinMultipartPartBytes || c.MultipartPartBytes > maxPart {
		return fmt.Errorf("multipart part bytes must be in [%d,%d]", MinMultipartPartBytes, maxPart)
	}
	if (c.MaxObjectBytes+c.MultipartPartBytes-1)/c.MultipartPartBytes > MaxMultipartParts {
		return fmt.Errorf("multipart part count exceeds S3 limit %d", MaxMultipartParts)
	}
	return nil
}

func validateS3Endpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return fmt.Errorf("invalid S3 endpoint")
	}
	return nil
}

func (s *S3) Stats() Snapshot { return s.stats.snapshot() }

var _ RequestBudget = (*S3)(nil)

// EarliestRequest implements RequestBudget.
func (s *S3) EarliestRequest(n int) time.Time { return s.budget.earliest(n) }

// MaxConcurrentRequests implements RequestBudget.
func (s *S3) MaxConcurrentRequests() int {
	if s.budget == nil {
		return 0
	}
	return s.budget.maxInFlight
}

// MaxQueuedRequests implements RequestBudget.
func (s *S3) MaxQueuedRequests() int {
	if s.budget == nil {
		return 0
	}
	return s.budget.maxQueued
}

func (s *S3) BudgetStats() BudgetSnapshot { return s.budget.snapshot() }

// ResponseStats counts the HTTP attempts of this store by outcome.
func (s *S3) ResponseStats() ResponseSnapshot { return s.stats.responseSnapshot() }

func s3Error(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return fmt.Errorf("%w: %s", ErrNotFound, api.ErrorCode())
		case "NoSuchUpload":
			return fmt.Errorf("%w: %s", ErrUploadNotFound, api.ErrorCode())
		case "InvalidRange":
			return sizeWrap{err}
		}
	}
	return err
}

// get reads the range [offset,offset+length) of an object, or with a zero
// length the whole object when it has at most max bytes.
func (s *S3) get(ctx context.Context, key string, offset, length, max int64) ([]byte, error) {
	if err := validKey(key); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	in := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)}
	if length > 0 {
		if err := checkRange(offset, length, s.max); err != nil {
			return nil, err
		}
		in.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
		max = length
	}
	out, err := s.client.GetObject(ctx, in)
	if err != nil {
		return nil, s3Error(err)
	}
	defer out.Body.Close()
	if out.ContentLength == nil || *out.ContentLength < 0 {
		return nil, fmt.Errorf("invalid or oversized S3 Content-Length")
	}
	if *out.ContentLength > max {
		return nil, sizeError("invalid or oversized S3 Content-Length")
	}
	if length > 0 {
		if err := validateS3RangeResponse(out, offset, length); err != nil {
			return nil, err
		}
	}
	b, err := readBounded(out.Body, max)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) != *out.ContentLength {
		return nil, io.ErrUnexpectedEOF
	}
	return b, nil
}

func validateS3RangeResponse(out *s3.GetObjectOutput, offset, length int64) error {
	if out.ContentLength == nil {
		return fmt.Errorf("truncated S3 range")
	}
	if *out.ContentLength != length {
		return sizeError("truncated S3 range")
	}
	var first, last, total int64
	if out.ContentRange == nil {
		return fmt.Errorf("S3 response lacks Content-Range")
	}
	n, err := fmt.Sscanf(*out.ContentRange, "bytes %d-%d/%d", &first, &last, &total)
	if err != nil || n != 3 || first != offset || last != offset+length-1 || total <= last || *out.ContentRange != fmt.Sprintf("bytes %d-%d/%d", first, last, total) {
		return fmt.Errorf("invalid S3 Content-Range")
	}
	return nil
}

func (s *S3) Get(ctx context.Context, key string) ([]byte, error) {
	return s.get(ctx, key, 0, 0, s.max)
}

// GetBounded is Get for an object of at most maxBytes: a larger
// Content-Length is refused before the body is read.
func (s *S3) GetBounded(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	if maxBytes < 0 {
		return nil, fmt.Errorf("invalid object size bound")
	}
	return s.get(ctx, key, 0, 0, min(maxBytes, s.max))
}
func (s *S3) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := checkRange(offset, length, s.max); err != nil {
		return nil, err
	}
	return s.get(ctx, key, offset, length, s.max)
}

// Put uploads under an attempt-unique key. The caller may retry identical bytes
// after an ambiguous response, but must never reuse the key for other contents.
// Content-MD5 is an upload-integrity check, not the durable content identity;
// archiver readback and Cold reads independently verify SHA-256.
func (s *S3) Put(ctx context.Context, key string, data []byte) error {
	return s.PutRecorded(ctx, key, data, nil)
}

func (s *S3) putSingle(ctx context.Context, key string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	digest := md5.Sum(data) //nolint:gosec // G401: S3 Content-MD5 compatibility; SHA-256 remains authoritative.
	in := &s3.PutObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key), Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))), ContentMD5: aws.String(base64.StdEncoding.EncodeToString(digest[:]))}
	_, err := s.client.PutObject(ctx, in)
	if err != nil {
		return s3Error(err)
	}
	return nil
}

var (
	_ BoundedGetter     = (*S3)(nil)
	_ Deleter           = (*S3)(nil)
	_ MultipartUploader = (*S3)(nil)
	_ MultipartAborter  = (*S3)(nil)
)

// Delete removes one object with an ordinary DeleteObject request, which the
// request budget covers like every other attempt. S3 answers success for a
// missing key; a provider that answers NoSuchKey is treated the same way.
func (s *S3) Delete(ctx context.Context, key string) error {
	if err := validKey(key); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)})
	if err != nil {
		if err = s3Error(err); errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	}
	return nil
}
