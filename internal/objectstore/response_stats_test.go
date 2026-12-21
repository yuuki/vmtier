package objectstore

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
)

type statusTransport struct {
	statuses []int
	next     int
}

func (t *statusTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	status := t.statuses[t.next]
	t.next++
	if status == 0 {
		return nil, errors.New("connection reset")
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("body")), Request: r}, nil
}

// Each HTTP attempt counts once by the class of its status, a failed attempt
// without a response as a transport error, and 429 and 503 as throttled.
func TestCountedTransportCountsResponsesByClass(t *testing.T) {
	var stats counters
	transport := countedTransport{base: &statusTransport{statuses: []int{200, 206, 304, 404, 429, 500, 503, 0}}, stats: &stats}
	for range 8 {
		req, err := http.NewRequest(http.MethodPut, "http://bucket.example/key", strings.NewReader("abc"))
		if err != nil {
			t.Fatal(err)
		}
		if resp, err := transport.RoundTrip(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		_, _ = io.Copy(io.Discard, req.Body)
	}
	got := stats.responseSnapshot()
	want := ResponseSnapshot{Responses: [len(ResponseClasses)]uint64{2, 1, 2, 2, 1}, Throttled: 2}
	if got != want {
		t.Fatalf("responses=%+v want %+v", got, want)
	}
	if s := stats.snapshot(); s.Puts != 8 || s.DownloadedBytes != 7*4 {
		t.Fatalf("attempt counters changed: %+v", s)
	}
}

// A read whose object has another size than the read expects is marked with
// ErrSizeMismatch and keeps its message; a missing object is not marked.
func TestSizeMismatchMarksReadsWithoutChangingMessages(t *testing.T) {
	s, err := NewLocal(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	if err := s.Put(ctx, "k", []byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	_, rangeErr := s.GetRange(ctx, "k", 4, 4)
	_, boundErr := s.GetBounded(ctx, "k", 5)
	_, missingErr := s.GetRange(ctx, "absent", 0, 1)
	for _, tc := range []struct {
		err     error
		message string
		marked  bool
	}{
		{rangeErr, "range exceeds object length", true},
		{boundErr, "invalid or oversized object", true},
		{missingErr, ErrNotFound.Error(), false},
		{s3Error(&smithy.GenericAPIError{Code: "InvalidRange", Message: "range"}), "api error InvalidRange: range", true},
	} {
		if tc.err == nil || tc.err.Error() != tc.message || errors.Is(tc.err, ErrSizeMismatch) != tc.marked {
			t.Fatalf("err=%v, want message %q marked=%v", tc.err, tc.message, tc.marked)
		}
	}
	var oversized strings.Builder
	oversized.WriteString("abc")
	if _, err := readBounded(strings.NewReader(oversized.String()), 2); err == nil || err.Error() != "object exceeds 2 byte limit" || !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("readBounded: %v", err)
	}
}
