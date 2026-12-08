package objectstore

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type multipartUploadState struct {
	key   string
	parts map[int]multipartPartState
}

type multipartPartState struct {
	etag string
	data []byte
}

// multipartS3 implements the S3 data-plane + multipart subset without
// conditional requests or object ETags. UploadPart returns an opaque non-MD5
// completion token so tests prove the client never relies on MD5/ETag equality
// or composite multipart ETags.
type multipartS3 struct {
	mu               sync.Mutex
	objects          map[string][]byte
	uploads          map[string]*multipartUploadState
	aborted          map[string]int
	nextUpload       int
	conditional      atomic.Int32
	badMD5           atomic.Int32
	listRejected     atomic.Int32
	minPartBytes     int64
	failPartNum      int
	failPartLeft     atomic.Int32
	failComplete     atomic.Int32
	complete200Error atomic.Int32
	abortDelay       time.Duration
	omitPartToken    bool
	// rateLimitBytesPerSec and requestRTT emulate a bounded link for measurement.
	rateLimitBytesPerSec float64
	requestRTT           time.Duration
	failAtByteOffset     int64
	failTransferLeft     atomic.Int32
	bytesReceived        atomic.Int64
	httpRequests         atomic.Int64
}

func newMultipartS3() *multipartS3 {
	return &multipartS3{
		objects:      map[string][]byte{},
		uploads:      map[string]*multipartUploadState{},
		aborted:      map[string]int{},
		minPartBytes: MinMultipartPartBytes,
	}
}

func (s *multipartS3) activeUploads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.uploads)
}

func (s *multipartS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.httpRequests.Add(1)
	if s.requestRTT > 0 {
		time.Sleep(s.requestRTT)
	}
	for key := range r.Header {
		low := strings.ToLower(key)
		if strings.HasPrefix(low, "if-") || strings.HasPrefix(low, "x-amz-copy-source-if-") {
			s.conditional.Add(1)
			xmlError(w, 501, "NotImplemented")
			return
		}
	}
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		xmlError(w, 403, "AccessDenied")
		return
	}
	if r.Header.Get("X-Amz-Sdk-Checksum-Algorithm") != "" || r.Header.Get("X-Amz-Checksum-Mode") != "" || r.Header.Get("X-Amz-Trailer") != "" || strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
		xmlError(w, 501, "UnexpectedChecksumNegotiation")
		return
	}
	q := r.URL.Query()
	switch r.Method {
	case http.MethodPost:
		if q.Has("uploads") {
			s.handleCreate(w, r)
			return
		}
		if q.Has("uploadId") {
			s.handleComplete(w, r, q.Get("uploadId"))
			return
		}
		xmlError(w, 405, "MethodNotAllowed")
	case http.MethodPut:
		if q.Has("uploadId") {
			s.handleUploadPart(w, r, q.Get("uploadId"), q.Get("partNumber"))
			return
		}
		s.handlePutObject(w, r)
	case http.MethodDelete:
		if q.Has("uploadId") {
			s.handleAbort(w, r, q.Get("uploadId"))
			return
		}
		s.mu.Lock()
		delete(s.objects, r.URL.Path)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		if q.Has("uploads") || q.Has("uploadId") {
			s.listRejected.Add(1)
			xmlError(w, 501, "NotImplemented")
			return
		}
		s.handleGet(w, r)
	default:
		xmlError(w, 405, "MethodNotAllowed")
	}
}

func (s *multipartS3) readBodyPaced(r *http.Request) ([]byte, bool, error) {
	if s.rateLimitBytesPerSec <= 0 && s.failAtByteOffset <= 0 {
		b, err := io.ReadAll(r.Body)
		s.bytesReceived.Add(int64(len(b)))
		return b, false, err
	}
	var buf bytes.Buffer
	chunk := make([]byte, 256<<10)
	var read int64
	for {
		n, err := r.Body.Read(chunk)
		if n > 0 {
			buf.Write(chunk[:n])
			read += int64(n)
			s.bytesReceived.Add(int64(n))
			if s.rateLimitBytesPerSec > 0 {
				time.Sleep(time.Duration(float64(n) / s.rateLimitBytesPerSec * float64(time.Second)))
			}
			if s.failAtByteOffset > 0 && read >= s.failAtByteOffset && s.failTransferLeft.Add(-1) >= 0 {
				return nil, true, nil
			}
		}
		if err == io.EOF {
			return buf.Bytes(), false, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
}

func (s *multipartS3) handleCreate(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.nextUpload++
	id := fmt.Sprintf("2~upload-%d", s.nextUpload)
	s.uploads[id] = &multipartUploadState{key: r.URL.Path, parts: map[int]multipartPartState{}}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>test</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, r.URL.Path, id)
}

func (s *multipartS3) handleUploadPart(w http.ResponseWriter, r *http.Request, uploadID, partNumRaw string) {
	partNum, err := strconv.Atoi(partNumRaw)
	if err != nil || partNum < 1 || partNum > MaxMultipartParts {
		xmlError(w, 400, "InvalidArgument")
		return
	}
	b, injected, err := s.readBodyPaced(r)
	if err != nil {
		xmlError(w, 400, "InvalidRequest")
		return
	}
	if injected {
		xmlError(w, 503, "SlowDown")
		return
	}
	digest := md5.Sum(b)
	if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(digest[:]) {
		s.badMD5.Add(1)
		xmlError(w, 400, "BadDigest")
		return
	}
	if s.failPartNum == partNum && s.failPartLeft.Add(-1) >= 0 {
		xmlError(w, 503, "SlowDown")
		return
	}
	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != r.URL.Path {
		s.mu.Unlock()
		xmlError(w, 404, "NoSuchUpload")
		return
	}
	// Deliberately use a non-MD5 opaque token so tests verify the client echoes
	// the server token rather than assuming ETag == hex(MD5).
	token := fmt.Sprintf(`"opaque-part-token-%s-%d"`, uploadID, partNum)
	up.parts[partNum] = multipartPartState{etag: token, data: append([]byte(nil), b...)}
	s.mu.Unlock()
	if !s.omitPartToken {
		w.Header().Set("ETag", token)
	}
	w.WriteHeader(http.StatusOK)
}

type completeXML struct {
	Parts []struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	} `xml:"Part"`
}

func (s *multipartS3) handleComplete(w http.ResponseWriter, r *http.Request, uploadID string) {
	b, err := io.ReadAll(r.Body)
	if err != nil {
		xmlError(w, 400, "InvalidRequest")
		return
	}
	if s.failComplete.Add(-1) >= 0 {
		xmlError(w, 503, "InternalError")
		return
	}
	if s.complete200Error.Add(-1) >= 0 {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>internal error after 200 header</Message></Error>`)
		return
	}
	var req completeXML
	if err := xml.Unmarshal(b, &req); err != nil || len(req.Parts) == 0 {
		xmlError(w, 400, "MalformedXML")
		return
	}
	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != r.URL.Path {
		s.mu.Unlock()
		xmlError(w, 404, "NoSuchUpload")
		return
	}
	var assembled bytes.Buffer
	prev := 0
	for i, part := range req.Parts {
		if part.PartNumber <= prev {
			s.mu.Unlock()
			xmlError(w, 400, "InvalidPartOrder")
			return
		}
		prev = part.PartNumber
		stored, exists := up.parts[part.PartNumber]
		if !exists || stored.etag != part.ETag {
			s.mu.Unlock()
			xmlError(w, 400, "InvalidPart")
			return
		}
		if i < len(req.Parts)-1 && int64(len(stored.data)) < s.minPartBytes {
			s.mu.Unlock()
			xmlError(w, 400, "EntityTooSmall")
			return
		}
		assembled.Write(stored.data)
	}
	s.objects[r.URL.Path] = assembled.Bytes()
	delete(s.uploads, uploadID)
	s.mu.Unlock()
	// Deliberately omit both HTTP ETag header and XML <ETag> to prove the client
	// never relies on multipart ETags.
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>test</Bucket><Key>%s</Key></CompleteMultipartUploadResult>`, r.URL.Path)
}

func (s *multipartS3) handleAbort(w http.ResponseWriter, r *http.Request, uploadID string) {
	if s.abortDelay > 0 {
		select {
		case <-time.After(s.abortDelay):
		case <-r.Context().Done():
			return
		}
	}
	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != r.URL.Path {
		s.mu.Unlock()
		xmlError(w, 404, "NoSuchUpload")
		return
	}
	delete(s.uploads, uploadID)
	s.aborted[uploadID]++
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *multipartS3) handlePutObject(w http.ResponseWriter, r *http.Request) {
	b, injected, err := s.readBodyPaced(r)
	if err != nil {
		xmlError(w, 400, "InvalidRequest")
		return
	}
	if injected {
		xmlError(w, 503, "SlowDown")
		return
	}
	digest := md5.Sum(b)
	if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(digest[:]) {
		s.badMD5.Add(1)
		xmlError(w, 400, "BadDigest")
		return
	}
	s.mu.Lock()
	s.objects[r.URL.Path] = append([]byte(nil), b...)
	s.mu.Unlock()
	w.WriteHeader(http.StatusOK) // deliberately no ETag
}

func (s *multipartS3) handleGet(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	b, ok := s.objects[r.URL.Path]
	b = append([]byte(nil), b...)
	s.mu.Unlock()
	if !ok {
		xmlError(w, 404, "NoSuchKey")
		return
	}
	w.Header().Set("Content-Length", fmt.Sprint(len(b)))
	w.WriteHeader(http.StatusOK) // deliberately no ETag
	_, _ = w.Write(b)
}

func s3MultipartForTest(t *testing.T, endpoint string, threshold, partBytes int64, attempts int) *S3 {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test-only")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-only-secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	s, err := NewS3(S3Config{
		Endpoint:                endpoint,
		Bucket:                  "test",
		MaxObjectBytes:          DefaultMaxObjectBytes,
		MaxAttempts:             attempts,
		Timeout:                 10 * time.Second,
		MultipartThresholdBytes: threshold,
		MultipartPartBytes:      partBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func deterministicPayload(size int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*31 + i/251) & 0xff)
	}
	return out
}

func TestS3MultipartConfigValidation(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test-only")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-only-secret")
	for _, tc := range []struct {
		name string
		cfg  S3Config
		ok   bool
	}{
		{"disabled", S3Config{Bucket: "test"}, true},
		{"part without threshold", S3Config{Bucket: "test", MultipartPartBytes: MinMultipartPartBytes}, false},
		{"threshold below 5MiB", S3Config{Bucket: "test", MultipartThresholdBytes: MinMultipartPartBytes - 1}, false},
		{"threshold above max object", S3Config{Bucket: "test", MaxObjectBytes: 8 << 20, MultipartThresholdBytes: 16 << 20}, false},
		{"part below 5MiB", S3Config{Bucket: "test", MultipartThresholdBytes: 16 << 20, MultipartPartBytes: MinMultipartPartBytes - 1}, false},
		{"part above threshold", S3Config{Bucket: "test", MultipartThresholdBytes: 8 << 20, MultipartPartBytes: 16 << 20}, false},
		{"default part at 16MiB threshold", S3Config{Bucket: "test", MultipartThresholdBytes: 16 << 20}, true},
		{"default part clamped to 5MiB threshold", S3Config{Bucket: "test", MultipartThresholdBytes: MinMultipartPartBytes}, true},
		{"explicit 5MiB part at 16MiB threshold", S3Config{Bucket: "test", MultipartThresholdBytes: 16 << 20, MultipartPartBytes: MinMultipartPartBytes}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewS3(tc.cfg)
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("expected validation error for %+v", tc.cfg)
			}
			if tc.ok && tc.cfg.MultipartThresholdBytes == MinMultipartPartBytes && s.multipartPartBytes != MinMultipartPartBytes {
				t.Fatalf("part bytes not clamped: %d", s.multipartPartBytes)
			}
			if tc.ok && tc.cfg.MultipartThresholdBytes == 16<<20 && tc.cfg.MultipartPartBytes == 0 && s.multipartPartBytes != DefaultMultipartPartBytes {
				t.Fatalf("default part bytes: got %d, want %d", s.multipartPartBytes, DefaultMultipartPartBytes)
			}
		})
	}
}

func TestS3MultipartThresholdAndRoundTrip(t *testing.T) {
	backend := newMultipartS3()
	srv := httptest.NewServer(backend)
	defer srv.Close()
	s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
	ctx := context.Background()

	// Below threshold -> single PutObject, onUploadID not called.
	small := deterministicPayload(1 << 20)
	var called bool
	if err := s.PutRecorded(ctx, "tenants/1:2/attempts/a/small.pack", small, func(context.Context, string) error {
		called = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("onUploadID called for single-PUT object")
	}
	if st := s.Stats(); st.Puts != 1 || st.MultipartCreates != 0 || st.MultipartParts != 0 || st.MultipartCompletes != 0 {
		t.Fatalf("unexpected single-PUT stats: %+v", st)
	}

	// At/above threshold (11 MiB = 5 + 5 + 1 MiB = 3 parts) -> multipart upload.
	large := deterministicPayload(11 << 20)
	var recordedID string
	if err := s.PutRecorded(ctx, "tenants/1:2/attempts/a/large.pack", large, func(_ context.Context, id string) error {
		recordedID = id
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if recordedID == "" {
		t.Fatal("upload ID was not passed to onUploadID")
	}
	got, err := s.Get(ctx, "tenants/1:2/attempts/a/large.pack")
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(got) != sha256.Sum256(large) {
		t.Fatal("assembled multipart object SHA-256 mismatch")
	}
	if backend.activeUploads() != 0 || backend.conditional.Load() != 0 || backend.badMD5.Load() != 0 || backend.listRejected.Load() != 0 {
		t.Fatalf("unexpected backend state: active=%d cond=%d md5=%d list=%d", backend.activeUploads(), backend.conditional.Load(), backend.badMD5.Load(), backend.listRejected.Load())
	}
	st := s.Stats()
	if st.MultipartCreates != 1 || st.MultipartParts != 3 || st.MultipartCompletes != 1 || st.MultipartAborts != 0 || st.Puts != 1 {
		t.Fatalf("unexpected multipart stats: %+v", st)
	}
}

func TestS3MultipartRetriesOnlyFailedPart(t *testing.T) {
	backend := newMultipartS3()
	backend.failPartNum = 2
	backend.failPartLeft.Store(1)
	srv := httptest.NewServer(backend)
	defer srv.Close()
	s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 2)
	opts := s.client.Options()
	opts.Retryer = retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = 2
		o.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
	})
	s.client = s3.New(opts)

	payload := deterministicPayload(11 << 20)
	if err := s.Put(context.Background(), "tenants/1:2/attempts/r/p.pack", payload); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(context.Background(), "tenants/1:2/attempts/r/p.pack")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("retry altered object: err=%v equal=%v", err, bytes.Equal(got, payload))
	}
	// 3 parts + 1 retry of part 2 = 4 part PUTs, not 6.
	if st := s.Stats(); st.MultipartCreates != 1 || st.MultipartParts != 4 || st.MultipartCompletes != 1 || st.MultipartAborts != 0 {
		t.Fatalf("unexpected retry stats: %+v", st)
	}
}

func TestS3MultipartAbortsOnFailuresAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	payload := deterministicPayload(11 << 20)

	t.Run("record callback fails", func(t *testing.T) {
		backend := newMultipartS3()
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		err := s.PutRecorded(ctx, "tenants/1:2/attempts/f/1.pack", payload, func(context.Context, string) error {
			return errors.New("ledger write failed")
		})
		if err == nil || !strings.Contains(err.Error(), "record multipart upload") {
			t.Fatalf("expected record error, got %v", err)
		}
		if backend.activeUploads() != 0 || s.Stats().MultipartParts != 0 || s.Stats().MultipartAborts != 1 {
			t.Fatalf("failed record did not abort before parts: active=%d stats=%+v", backend.activeUploads(), s.Stats())
		}
	})

	t.Run("part upload fails", func(t *testing.T) {
		backend := newMultipartS3()
		backend.failPartNum = 2
		backend.failPartLeft.Store(5)
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		var uploadID string
		err := s.PutRecorded(ctx, "tenants/1:2/attempts/f/2.pack", payload, func(_ context.Context, id string) error {
			uploadID = id
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "upload part 2") {
			t.Fatalf("expected part 2 error, got %v", err)
		}
		if backend.activeUploads() != 0 || s.Stats().MultipartAborts != 1 {
			t.Fatalf("failed part did not abort: active=%d stats=%+v", backend.activeUploads(), s.Stats())
		}
		// Repeating AbortMultipartUpload after it was already aborted must return (false, nil).
		if aborted, err := s.AbortMultipartUpload(ctx, "tenants/1:2/attempts/f/2.pack", uploadID); err != nil || aborted {
			t.Fatalf("idempotent abort: aborted=%v err=%v", aborted, err)
		}
	})

	t.Run("complete fails", func(t *testing.T) {
		backend := newMultipartS3()
		backend.failComplete.Store(5)
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		err := s.Put(ctx, "tenants/1:2/attempts/f/3.pack", payload)
		if err == nil || !strings.Contains(err.Error(), "complete multipart upload") {
			t.Fatalf("expected complete error, got %v", err)
		}
		if backend.activeUploads() != 0 || s.Stats().MultipartAborts != 1 {
			t.Fatalf("failed complete did not abort: active=%d stats=%+v", backend.activeUploads(), s.Stats())
		}
	})

	t.Run("complete HTTP 200 XML error fails and aborts cleanly", func(t *testing.T) {
		backend := newMultipartS3()
		backend.complete200Error.Store(5)
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		err := s.Put(ctx, "tenants/1:2/attempts/f/3b.pack", payload)
		if err == nil || !strings.Contains(err.Error(), "InternalError") {
			t.Fatalf("expected HTTP 200 XML InternalError, got %v", err)
		}
		if backend.activeUploads() != 0 || s.Stats().MultipartAborts != 1 {
			t.Fatalf("200-OK XML error did not abort: active=%d stats=%+v", backend.activeUploads(), s.Stats())
		}
		if bs := s.BudgetStats(); bs.InFlightRequests != 0 || bs.QueuedRequests != 0 {
			t.Fatalf("budget leaked after 200-OK XML error: %+v", bs)
		}
	})

	t.Run("missing part token fails and aborts", func(t *testing.T) {
		backend := newMultipartS3()
		backend.omitPartToken = true
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		err := s.Put(ctx, "tenants/1:2/attempts/f/4.pack", payload)
		if err == nil || !strings.Contains(err.Error(), "missing part completion token") {
			t.Fatalf("expected missing token error, got %v", err)
		}
		if backend.activeUploads() != 0 || s.Stats().MultipartAborts != 1 {
			t.Fatalf("missing token did not abort: active=%d stats=%+v", backend.activeUploads(), s.Stats())
		}
	})

	t.Run("canceled context still aborts", func(t *testing.T) {
		backend := newMultipartS3()
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		cctx, cancel := context.WithCancel(ctx)
		err := s.PutRecorded(cctx, "tenants/1:2/attempts/f/5.pack", payload, func(context.Context, string) error {
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected canceled error, got %v", err)
		}
		if backend.activeUploads() != 0 || s.Stats().MultipartAborts != 1 {
			t.Fatalf("canceled upload did not abort: active=%d stats=%+v", backend.activeUploads(), s.Stats())
		}
	})

	t.Run("abort timeout does not hijack primary canceled cause", func(t *testing.T) {
		backend := newMultipartS3()
		backend.abortDelay = 300 * time.Millisecond
		srv := httptest.NewServer(backend)
		defer srv.Close()
		s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
		s.timeout = 80 * time.Millisecond
		cctx, cancel := context.WithCancel(ctx)
		err := s.PutRecorded(cctx, "tenants/1:2/attempts/f/6.pack", payload, func(context.Context, string) error {
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected primary context.Canceled, got %v", err)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("secondary abort timeout hijacked errors.Is(context.DeadlineExceeded): %v", err)
		}
		if !strings.Contains(err.Error(), "abort multipart upload:") {
			t.Fatalf("expected abort error text preserved in message, got %v", err)
		}
	})
}

func TestS3MultipartCorruptPartRejectedByContentMD5(t *testing.T) {
	backend := newMultipartS3()
	srv := httptest.NewServer(backend)
	defer srv.Close()
	s := s3MultipartForTest(t, srv.URL, 10<<20, 5<<20, 1)
	opts := s.client.Options()
	opts.HTTPClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "2" {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			_ = r.Body.Close()
			body[0] ^= 1
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	s.client = s3.New(opts)

	err := s.Put(context.Background(), "tenants/1:2/attempts/c/bad.pack", deterministicPayload(11<<20))
	if err == nil || !strings.Contains(err.Error(), "BadDigest") {
		t.Fatalf("corrupt part accepted: %v", err)
	}
	if backend.badMD5.Load() != 1 || backend.activeUploads() != 0 {
		t.Fatalf("corrupt part state: badMD5=%d active=%d", backend.badMD5.Load(), backend.activeUploads())
	}
}

func TestS3BudgetCoversMultipartCreatePartsRetriesCompleteAndAbort(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test-only")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-only-secret")
	t.Setenv("AWS_SESSION_TOKEN", "")

	backend := newMultipartS3()
	backend.failPartNum = 2
	backend.failPartLeft.Store(1)
	var active, peak atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := active.Add(1)
		defer active.Add(-1)
		for prev := peak.Load(); n > prev && !peak.CompareAndSwap(prev, n); prev = peak.Load() {
		}
		backend.ServeHTTP(w, r)
	}))
	defer srv.Close()

	s, err := NewS3(S3Config{
		Endpoint:                srv.URL,
		Bucket:                  "test",
		MaxObjectBytes:          DefaultMaxObjectBytes,
		MaxAttempts:             2,
		Timeout:                 10 * time.Second,
		RequestsPerSecond:       50,
		MaxConcurrentRequests:   1,
		MaxQueuedRequests:       8,
		MultipartThresholdBytes: 10 << 20,
		MultipartPartBytes:      5 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := s.client.Options()
	opts.Retryer = retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = 2
		o.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
	})
	s.client = s3.New(opts)

	// 1 create + 3 parts + 1 part-2 retry + 1 complete = 6 budgeted attempts.
	payload := deterministicPayload(11 << 20)
	if err := s.Put(context.Background(), "tenants/1:2/attempts/b/ok.pack", payload); err != nil {
		t.Fatal(err)
	}
	// Now force an abort path: 1 create + 1 part-1 + 2 part-2 failures + 1 abort = 5 attempts.
	backend.failPartNum = 2
	backend.failPartLeft.Store(5)
	if err := s.Put(context.Background(), "tenants/1:2/attempts/b/fail.pack", payload); err == nil {
		t.Fatal("expected part-2 failure")
	}
	budget := s.BudgetStats()
	// 6 + 5 = 11 total HTTP attempts through the shared budget, zero leaked permits.
	if budget.Attempts != 11 || budget.InFlightRequests != 0 || budget.QueuedRequests != 0 || peak.Load() != 1 {
		t.Fatalf("unexpected multipart budget stats: %+v peak=%d", budget, peak.Load())
	}
}

// TestMultipartMeasurement compares single-PUT and multipart upload under a
// transient 503 failure at 75% transfer, recording the numbers cited in ADR 0016.
// Set VMTIER_MEASURE_MULTIPART=1 to run the full 8..64 MiB matrix.
func TestMultipartMeasurement(t *testing.T) {
	sizes := []int{16}
	parts := []int{0, 8}
	faults := []bool{true}
	if os.Getenv("VMTIER_MEASURE_MULTIPART") == "1" {
		sizes = []int{8, 16, 32, 64}
		parts = []int{0, 5, 8, 16}
		faults = []bool{false, true}
	}
	for _, sizeMiB := range sizes {
		payload := deterministicPayload(sizeMiB << 20)
		for _, partMiB := range parts {
			for _, fault := range faults {
				backend := newMultipartS3()
				if fault {
					if partMiB == 0 {
						backend.failAtByteOffset = int64(sizeMiB<<20) * 3 / 4
					} else {
						backend.failAtByteOffset = int64(partMiB<<20) * 3 / 4
					}
					backend.failTransferLeft.Store(1)
				}
				srv := httptest.NewServer(backend)
				threshold, part := int64(0), int64(0)
				if partMiB > 0 {
					threshold = int64(partMiB << 20)
					part = int64(partMiB << 20)
				}
				s := s3MultipartForTest(t, srv.URL, threshold, part, 2)
				opts := s.client.Options()
				opts.Retryer = retry.NewStandard(func(o *retry.StandardOptions) {
					o.MaxAttempts = 2
					o.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
				})
				s.client = s3.New(opts)
				err := s.Put(context.Background(), fmt.Sprintf("tenants/1:2/attempts/m/%d-%d-%v.pack", sizeMiB, partMiB, fault), payload)
				srv.Close()
				if err != nil {
					t.Fatalf("size=%dMiB part=%dMiB fault=%v: %v", sizeMiB, partMiB, fault, err)
				}
				received := backend.bytesReceived.Load()
				retransmitted := received - int64(len(payload))
				if fault && partMiB > 0 && partMiB <= sizeMiB && retransmitted > int64(partMiB<<20) {
					t.Fatalf("size=%dMiB part=%dMiB retransmitted %d bytes (> %dMiB)", sizeMiB, partMiB, retransmitted, partMiB)
				}
				t.Logf("size=%2dMiB part=%2dMiB fault=%-5v requests=%2d received=%8.2fMiB retransmitted=%6.2fMiB",
					sizeMiB, partMiB, fault, backend.httpRequests.Load(), float64(received)/(1<<20), float64(retransmitted)/(1<<20))
			}
		}
	}
}

// TestS3MultipartThroughCompatProxy exercises the real Go S3 multipart client
// through scripts/s3_compat_proxy.py (allowing multipart while rejecting
// conditional headers and LIST multipart, validating Content-MD5, and
// stripping object and CompleteMultipartUpload ETags).
func TestS3MultipartThroughCompatProxy(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	scriptsDir, err := filepath.Abs(filepath.Join("..", "..", "scripts"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(scriptsDir, "s3_compat_proxy.py")); err != nil {
		t.Fatalf("missing s3_compat_proxy.py: %v", err)
	}

	// Wrap multipartS3 to also return ETags on single PUT, GET, and Complete
	// so the proxy must strip them.
	backend := newMultipartS3()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method == http.MethodPost && q.Has("uploadId") {
			rec := httptest.NewRecorder()
			backend.ServeHTTP(rec, r)
			body := strings.Replace(rec.Body.String(), "</CompleteMultipartUploadResult>", `<ETag>"composite-etag-3"</ETag></CompleteMultipartUploadResult>`, 1)
			w.Header().Set("Content-Type", "application/xml")
			w.Header().Set("ETag", `"composite-etag-3"`)
			w.WriteHeader(rec.Code)
			_, _ = io.WriteString(w, body)
			return
		}
		if r.Method == http.MethodGet || (r.Method == http.MethodPut && !q.Has("uploadId")) {
			w.Header().Set("ETag", `"object-etag"`)
		}
		backend.ServeHTTP(w, r)
	}))
	defer upstream.Close()

	driver := `
import json, sys
sys.path.insert(0, sys.argv[1])
from s3_compat_proxy import S3CompatibilityProxy
proxy = S3CompatibilityProxy(sys.argv[2])
print(proxy.url, flush=True)
sys.stdin.readline()
print(json.dumps(proxy.snapshot()), flush=True)
proxy.close()
`
	cmd := exec.Command(python, "-c", driver, scriptsDir, upstream.URL)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	var urlBuf bytes.Buffer
	one := make([]byte, 1)
	for {
		n, err := stdout.Read(one)
		if err != nil {
			t.Fatalf("read proxy URL: %v", err)
		}
		if n == 1 && one[0] == '\n' {
			break
		}
		urlBuf.Write(one[:n])
	}
	proxyURL := strings.TrimSpace(urlBuf.String())

	s := s3MultipartForTest(t, proxyURL, 10<<20, 5<<20, 1)
	ctx := context.Background()
	payload := deterministicPayload(11 << 20)
	if err := s.Put(ctx, "tenants/1:2/attempts/proxy/large.pack", payload); err != nil {
		t.Fatalf("multipart Put through compat proxy: %v", err)
	}
	got, err := s.Get(ctx, "tenants/1:2/attempts/proxy/large.pack")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read-back through compat proxy: err=%v equal=%v", err, bytes.Equal(got, payload))
	}
	// Also exercise failure + abort through the compat proxy.
	backend.failPartNum = 2
	backend.failPartLeft.Store(1)
	if err := s.Put(ctx, "tenants/1:2/attempts/proxy/fail.pack", payload); err == nil {
		t.Fatal("expected part 2 failure")
	}
	if backend.activeUploads() != 0 {
		t.Fatalf("failed upload not aborted through proxy: active=%d", backend.activeUploads())
	}

	if _, err := io.WriteString(stdin, "done\n"); err != nil {
		t.Fatal(err)
	}
	snapBytes, err := io.ReadAll(stdout)
	if err != nil {
		t.Fatal(err)
	}
	var snap map[string]int
	if err := json.Unmarshal(snapBytes, &snap); err != nil {
		t.Fatalf("decode proxy snapshot %q: %v", snapBytes, err)
	}
	if snap["conditional_requests_rejected"] != 0 || snap["list_multipart_rejected"] != 0 || snap["bad_content_md5"] != 0 {
		t.Fatalf("unexpected rejected requests: %+v", snap)
	}
	if snap["put_requests"] != snap["put_content_md5"] || snap["put_requests"] != 5 {
		t.Fatalf("not every PUT/UploadPart carried valid Content-MD5: %+v", snap)
	}
	if snap["multipart_create_requests"] != 2 || snap["multipart_part_requests"] != 5 || snap["multipart_complete_requests"] != 1 || snap["multipart_abort_requests"] != 1 {
		t.Fatalf("unexpected multipart proxy counts: %+v", snap)
	}
	if snap["etag_headers_removed"] < 3 {
		t.Fatalf("expected object and completion ETags stripped: %+v", snap)
	}
}
