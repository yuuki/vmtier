package simtest

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/yuuki/vmtier/internal/objectstore"
)

const testS3Key = "tenants/0:0/attempts/a/x.json"

// newS3Client returns a real S3 client of the task for the endpoint. The
// client makes one attempt for each request and uploads an object of 5 MiB or
// more in parts of 5 MiB.
func newS3Client(t *testing.T, f *S3, task string) *objectstore.S3 {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "simtest")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "simtest")
	previous := http.DefaultTransport
	http.DefaultTransport = f
	defer func() { http.DefaultTransport = previous }()
	client, err := objectstore.NewS3(objectstore.S3Config{
		Endpoint: f.Endpoint(task, "s3.simtest.invalid"), Bucket: f.Bucket(), Prefix: f.Prefix(), MaxObjectBytes: 64 << 20,
		MultipartThresholdBytes: objectstore.MinMultipartPartBytes, MultipartPartBytes: objectstore.MinMultipartPartBytes,
		MaxAttempts: 1, Timeout: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// twoParts is an object that the client uploads in two parts.
func twoParts() []byte {
	data := make([]byte, objectstore.MinMultipartPartBytes+1000)
	for i := range data {
		data[i] = byte(i * 7)
	}
	return data
}

// steps grants the pending calls of the task one after the other and
// returns the names of the calls made.
func steps(t *testing.T, s *Sim, task string, outcomes ...Outcome) []string {
	t.Helper()
	var names []string
	for _, outcome := range outcomes {
		if s.Pending(task) == nil {
			t.Fatalf("%s has no pending call after %v", task, names)
		}
		names = append(names, s.Step(task, outcome).Name)
	}
	return names
}

func TestS3MultipartUploadIsOneCallForEachRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New()
		f := s.S3()
		client := newS3Client(t, f, "writer")
		data := twoParts()
		var recorded string
		s.Go("writer", func() error {
			return client.PutRecorded(context.Background(), testS3Key, data, func(_ context.Context, id string) error {
				recorded = id
				return nil
			})
		})
		if got := steps(t, s, "writer", OK, OK); got[0] != "CreateMultipartUpload" || got[1] != "UploadPart" {
			t.Fatalf("calls: %v", got)
		}
		uploads := f.Uploads()
		if len(uploads) != 1 || uploads[0].ID != recorded || uploads[0].Key != testS3Key || uploads[0].Parts != 1 {
			t.Fatalf("after the first part: %+v, recorded upload ID %q", uploads, recorded)
		}
		if part, _ := s.Pending("writer").Arg.(S3Part); part.Number != 2 || len(part.Data) != 1000 {
			t.Fatalf("the second part: number %d, %d bytes", part.Number, len(part.Data))
		}
		if got := steps(t, s, "writer", OK, OK); got[0] != "UploadPart" || got[1] != "CompleteMultipartUpload" {
			t.Fatalf("calls: %v", got)
		}
		if err, done := s.Result("writer"); !done || err != nil {
			t.Fatalf("the upload returned %v (done: %t)", err, done)
		}
		if stored, ok := f.Object(testS3Key); !ok || !bytes.Equal(stored, data) || len(f.Uploads()) != 0 {
			t.Fatalf("the object is stored: %t, equal: %t; open uploads: %v", ok, bytes.Equal(stored, data), f.Uploads())
		}

		// Another task reads the object.
		reader := newS3Client(t, f, "reader")
		s.Go("reader", func() error {
			whole, err := reader.Get(context.Background(), testS3Key)
			if err != nil || !bytes.Equal(whole, data) {
				return errors.Join(err, errors.New("the read returned other bytes"))
			}
			return nil
		})
		if got := steps(t, s, "reader", OK); got[0] != "Get" {
			t.Fatalf("calls: %v", got)
		}
		if err, done := s.Result("reader"); !done || err != nil {
			t.Fatalf("the read returned %v (done: %t)", err, done)
		}
	})
}

func TestS3MultipartFailuresAndAborts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New()
		f := s.S3()
		client := newS3Client(t, f, "writer")
		data := twoParts()
		put := func() {
			s.Go("writer", func() error { return client.PutRecorded(context.Background(), testS3Key, data, nil) })
		}

		// A creation that loses its reply leaves an upload without parts,
		// and the client makes no further call: it has no upload ID.
		put()
		steps(t, s, "writer", Lost)
		if err, done := s.Result("writer"); !done || !errors.Is(err, ErrLostReply) {
			t.Fatalf("after the lost creation: %v (done: %t)", err, done)
		}
		if uploads := f.Uploads(); len(uploads) != 1 || uploads[0].Parts != 0 {
			t.Fatalf("after the lost creation: %+v", uploads)
		}

		// A part that fails is followed by the client's abort, which waits
		// for its grant past its deadline of a few seconds.
		put()
		steps(t, s, "writer", OK, OK, Fail)
		s.Advance(time.Hour)
		if pending := s.Pending("writer"); pending == nil || pending.Name != "AbortMultipartUpload" {
			t.Fatalf("after the failed part and an hour, the writer waits at %v", pending)
		}
		if uploads := f.Uploads(); len(uploads) != 2 || uploads[1].Parts != 1 {
			t.Fatalf("before the abort: %+v", uploads)
		}
		steps(t, s, "writer", OK)
		if err, done := s.Result("writer"); !done || !errors.Is(err, ErrInjected) {
			t.Fatalf("after the abort: %v (done: %t)", err, done)
		}
		if uploads := f.Uploads(); len(uploads) != 1 || uploads[0].Parts != 0 {
			t.Fatalf("after the abort: %+v", uploads)
		}

		// Another process aborts the upload: the next part is refused, and
		// the client's own abort finds no upload.
		put()
		steps(t, s, "writer", OK, OK)
		id := f.Uploads()[1].ID
		collector := newS3Client(t, f, "collector")
		s.Go("collector", func() error {
			aborted, err := collector.AbortMultipartUpload(context.Background(), testS3Key, id)
			if err == nil && !aborted {
				err = errors.New("the abort found no upload")
			}
			return err
		})
		steps(t, s, "collector", OK)
		if err, done := s.Result("collector"); !done || err != nil {
			t.Fatalf("the collector's abort: %v (done: %t)", err, done)
		}
		refused := s.Step("writer", OK)
		if refused.Name != "UploadPart" || refused.Error != "NoSuchUpload" {
			t.Fatalf("the part after the abort: %s", refused)
		}
		if last := s.Step("writer", OK); last.Name != "AbortMultipartUpload" || last.Error != "NoSuchUpload" {
			t.Fatalf("the client's abort: %s", last)
		}
		if err, done := s.Result("writer"); !done || !errors.Is(err, objectstore.ErrUploadNotFound) {
			t.Fatalf("after the refused part: %v (done: %t)", err, done)
		}

		// A completion that is torn answers success and stores other bytes
		// of the same length or fewer.
		put()
		s.FlipDamage = true
		steps(t, s, "writer", OK, OK, OK, Torn)
		if err, done := s.Result("writer"); !done || err != nil {
			t.Fatalf("after the torn completion: %v (done: %t)", err, done)
		}
		if stored, ok := f.Object(testS3Key); !ok || len(stored) != len(data) || bytes.Equal(stored, data) {
			t.Fatalf("the torn completion stored the object: %t, %d bytes, equal: %t", ok, len(stored), bytes.Equal(stored, data))
		}
	})
}

func TestS3ObjectRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New()
		f := s.S3()
		client := newS3Client(t, f, "task")
		small := []byte("0123456789")
		var got []byte
		s.Go("task", func() error {
			ctx := context.Background()
			if err := client.Put(ctx, testS3Key, small); err != nil {
				return err
			}
			var err error
			if got, err = client.GetRange(ctx, testS3Key, 2, 3); err != nil {
				return err
			}
			if _, err = client.Get(ctx, "tenants/0:0/attempts/a/absent"); !errors.Is(err, objectstore.ErrNotFound) {
				return errors.Join(err, errors.New("a read of an absent object did not answer not found"))
			}
			return client.Delete(ctx, testS3Key)
		})
		if names := steps(t, s, "task", OK, OK, OK, OK); names[0] != "Put" || names[1] != "GetRange" || names[2] != "Get" || names[3] != "Delete" {
			t.Fatalf("calls: %v", names)
		}
		if err, done := s.Result("task"); !done || err != nil {
			t.Fatalf("the task returned %v (done: %t)", err, done)
		}
		if string(got) != "234" || len(f.Keys()) != 0 {
			t.Fatalf("the range holds %q; stored keys: %v", got, f.Keys())
		}
	})
}
