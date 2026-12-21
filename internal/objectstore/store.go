// Package objectstore supplies blob I/O, without catalog or CAS operations.
// Callers allocate a fresh key for each archive attempt, retry only identical
// bytes under that key, and verify application-level SHA-256 checksums.
package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync/atomic"
	"unicode/utf8"
)

var (
	ErrNotFound       = errors.New("object not found")
	ErrUploadNotFound = errors.New("multipart upload not found")
	ErrKeyReuse       = errors.New("blob key reused with different bytes")
)

const (
	DefaultMaxObjectBytes int64 = 64 << 20
	// MinMultipartPartBytes is the S3 minimum size for every non-final part (5 MiB).
	MinMultipartPartBytes int64 = 5 << 20
	// DefaultMultipartPartBytes is the default part size when multipart upload is enabled (8 MiB).
	DefaultMultipartPartBytes int64 = 8 << 20
	// MaxMultipartPartBytes bounds one uploaded part to the default pack ceiling (64 MiB).
	MaxMultipartPartBytes int64 = 64 << 20
	// MaxMultipartParts is the S3 maximum part count per multipart upload.
	MaxMultipartParts = 10000
)

// BlobStore deliberately has no compare-and-swap, ETag or list API, and no
// delete either: deletion is the separate Deleter. Put is an ordinary upload,
// not a conditional create. Callers must never use it to overwrite published
// objects or mutable catalog state. Local catches accidental key reuse; S3
// does not promise to reject an existing key.
type BlobStore interface {
	Get(context.Context, string) ([]byte, error)
	GetRange(context.Context, string, int64, int64) ([]byte, error)
	Put(context.Context, string, []byte) error
}

// BoundedGetter reads a whole object whose size the caller already knows an
// upper bound of, such as a pack index whose length the catalog records. An
// object above maxBytes is refused before its body is read, so a store that
// returns a different object cannot make the caller buffer up to the store's
// general object limit. maxBytes above that limit is clamped to it.
type BoundedGetter interface {
	GetBounded(ctx context.Context, key string, maxBytes int64) ([]byte, error)
}

// GetAtMost reads a whole object of at most maxBytes from s. A store without
// a size-bounded read falls back to Get and its general object limit.
func GetAtMost(ctx context.Context, s BlobStore, key string, maxBytes int64) ([]byte, error) {
	if bounded, ok := s.(BoundedGetter); ok {
		return bounded.GetBounded(ctx, key, maxBytes)
	}
	return s.Get(ctx, key)
}

// Deleter removes one object with an ordinary, unconditional request. Only
// garbage collection uses it, for keys that the catalog recorded as uploads of
// attempts that never published and then claimed. A missing object counts as
// deleted, so a repeated deletion succeeds.
type Deleter interface {
	Delete(context.Context, string) error
}

// MultipartUploader uploads an object, using S3 multipart upload when its size
// reaches the configured threshold. When multipart upload is used, onUploadID
// (if non-nil) runs after CreateMultipartUpload and before the first UploadPart
// so the caller can durably record the upload ID for crash cleanup.
type MultipartUploader interface {
	PutRecorded(ctx context.Context, key string, data []byte, onUploadID func(ctx context.Context, uploadID string) error) error
}

// MultipartAborter cancels an incomplete multipart upload. It returns
// (true, nil) when an active upload was aborted and (false, nil) when the
// upload was already absent (NoSuchUpload), so retries and crash cleanup are
// idempotent without double-counting absent uploads.
type MultipartAborter interface {
	AbortMultipartUpload(ctx context.Context, key, uploadID string) (aborted bool, err error)
}

type Snapshot struct {
	Gets               uint64 `json:"gets"`
	RangeGets          uint64 `json:"range_gets"`
	Puts               uint64 `json:"puts"`
	Deletes            uint64 `json:"deletes"`
	MultipartCreates   uint64 `json:"multipart_creates,omitempty"`
	MultipartParts     uint64 `json:"multipart_parts,omitempty"`
	MultipartCompletes uint64 `json:"multipart_completes,omitempty"`
	MultipartAborts    uint64 `json:"multipart_aborts,omitempty"`
	DownloadedBytes    uint64 `json:"downloaded_bytes"`
	UploadedBytes      uint64 `json:"uploaded_bytes"`
}

type counters struct {
	gets, ranges, puts, deletes               atomic.Uint64
	mpCreates, mpParts, mpCompletes, mpAborts atomic.Uint64
	downloaded, uploaded                      atomic.Uint64
	// responses counts HTTP attempts by ResponseClasses; throttled counts
	// the 429 and 503 responses, which S3 services use to slow clients.
	responses [len(ResponseClasses)]atomic.Uint64
	throttled atomic.Uint64
}

// ResponseClasses name the outcomes of an HTTP attempt: the status class of
// its response, or a transport error without a response.
var ResponseClasses = [...]string{"2xx", "3xx", "4xx", "5xx", "transport_error"}

// ResponseSnapshot counts the HTTP attempts of an S3 store by outcome.
type ResponseSnapshot struct {
	// Responses is indexed like ResponseClasses.
	Responses [len(ResponseClasses)]uint64
	Throttled uint64
}

func (c *counters) recordResponse(status int, err error) {
	class := len(ResponseClasses) - 1
	if err == nil && status >= 200 && status < 600 {
		class = status/100 - 2
	}
	c.responses[class].Add(1)
	if err == nil && (status == 429 || status == 503) {
		c.throttled.Add(1)
	}
}

func (c *counters) responseSnapshot() ResponseSnapshot {
	var s ResponseSnapshot
	for i := range c.responses {
		s.Responses[i] = c.responses[i].Load()
	}
	s.Throttled = c.throttled.Load()
	return s
}

func (c *counters) snapshot() Snapshot {
	return Snapshot{
		Gets:               c.gets.Load(),
		RangeGets:          c.ranges.Load(),
		Puts:               c.puts.Load(),
		Deletes:            c.deletes.Load(),
		MultipartCreates:   c.mpCreates.Load(),
		MultipartParts:     c.mpParts.Load(),
		MultipartCompletes: c.mpCompletes.Load(),
		MultipartAborts:    c.mpAborts.Load(),
		DownloadedBytes:    c.downloaded.Load(),
		UploadedBytes:      c.uploaded.Load(),
	}
}

func validKey(key string) error {
	if key == "" || len(key) > 1024 || strings.HasPrefix(key, "/") || path.Clean(key) != key || strings.ContainsAny(key, "\\\x00\r\n") {
		return fmt.Errorf("invalid object key")
	}
	for _, part := range strings.Split(key, "/") {
		if strings.HasPrefix(part, ".") {
			return fmt.Errorf("invalid object key component")
		}
	}
	return nil
}

// ValidUploadID checks that id is a bounded, printable UTF-8 S3 multipart
// upload identifier without ASCII control characters.
func ValidUploadID(id string) error {
	if len(id) == 0 || len(id) > 1024 || !utf8.ValidString(id) {
		return fmt.Errorf("invalid multipart upload ID")
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] == 0x7f {
			return fmt.Errorf("invalid multipart upload ID")
		}
	}
	return nil
}

func checkRange(offset, length, max int64) error {
	if offset < 0 || length <= 0 || length > max || offset > int64(^uint64(0)>>1)-length {
		return fmt.Errorf("invalid or oversized object range")
	}
	return nil
}

// ErrSizeMismatch marks a read whose object does not have the size that the
// read expects: it is larger than the bound of a whole read, or too short for
// the requested range. When the bound or the range comes from the recorded
// size of an immutable object, the object is not the one that was recorded.
var ErrSizeMismatch = errors.New("object size differs from the read")

// sizeError keeps the message of a size mismatch and matches ErrSizeMismatch
// with errors.Is.
type sizeError string

func (e sizeError) Error() string        { return string(e) }
func (e sizeError) Is(target error) bool { return target == ErrSizeMismatch }

// sizeWrap marks err, keeping its message and its chain, as a size mismatch.
type sizeWrap struct{ err error }

func (e sizeWrap) Error() string        { return e.err.Error() }
func (e sizeWrap) Unwrap() error        { return e.err }
func (e sizeWrap) Is(target error) bool { return target == ErrSizeMismatch }

func readBounded(r io.Reader, max int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, sizeError(fmt.Sprintf("object exceeds %d byte limit", max))
	}
	return b, nil
}
