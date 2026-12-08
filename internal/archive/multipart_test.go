package archive

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
)

// multipartTestStore wraps an objectstore.BlobStore (and Deleter) to exercise
// the archive/compaction/GC multipart lifecycle cleanly with deterministic
// upload IDs, active-upload tracking, and crash/abort fault injection.
type multipartTestStore struct {
	objectstore.BlobStore
	mu              sync.Mutex
	threshold       int64
	nextID          int
	activeUploads   map[string]string // uploadID -> key
	abortedUploads  map[string]int
	crashAfterRec   bool
	failAbortOnce   bool
	failDeleteOnce  bool
	onRecordAttempt func(ctx context.Context, key, uploadID string)
}

func newMultipartTestStore(base objectstore.BlobStore, threshold int64) *multipartTestStore {
	return &multipartTestStore{
		BlobStore:      base,
		threshold:      threshold,
		activeUploads:  map[string]string{},
		abortedUploads: map[string]int{},
	}
}

var (
	_ objectstore.MultipartUploader = (*multipartTestStore)(nil)
	_ objectstore.MultipartAborter  = (*multipartTestStore)(nil)
	_ objectstore.Deleter           = (*multipartTestStore)(nil)
)

func (m *multipartTestStore) PutRecorded(ctx context.Context, key string, data []byte, onUploadID func(context.Context, string) error) error {
	if int64(len(data)) < m.threshold {
		return m.BlobStore.Put(ctx, key, data)
	}
	m.mu.Lock()
	m.nextID++
	uploadID := fmt.Sprintf("mp-upload-%d", m.nextID)
	m.activeUploads[uploadID] = key
	crash := m.crashAfterRec
	hookFn := m.onRecordAttempt
	m.mu.Unlock()

	if hookFn != nil {
		hookFn(ctx, key, uploadID)
	}
	if onUploadID != nil {
		if err := onUploadID(ctx, uploadID); err != nil {
			_ = m.AbortMultipartUpload(context.WithoutCancel(ctx), key, uploadID)
			return fmt.Errorf("record multipart upload: %w", err)
		}
	}
	if crash {
		// Simulate SIGKILL after parts were uploaded: leave activeUploads[uploadID]
		// un-aborted and do not complete the object.
		return errors.New("simulated crash mid-multipart upload")
	}
	if err := m.BlobStore.Put(ctx, key, data); err != nil {
		_ = m.AbortMultipartUpload(context.WithoutCancel(ctx), key, uploadID)
		return err
	}
	m.mu.Lock()
	delete(m.activeUploads, uploadID)
	m.mu.Unlock()
	return nil
}

func (m *multipartTestStore) AbortMultipartUpload(_ context.Context, key, uploadID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failAbortOnce {
		m.failAbortOnce = false
		return errors.New("transient abort error")
	}
	if existingKey, ok := m.activeUploads[uploadID]; ok && existingKey == key {
		delete(m.activeUploads, uploadID)
	}
	m.abortedUploads[uploadID]++
	return nil
}

func (m *multipartTestStore) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	fail := m.failDeleteOnce
	if fail {
		m.failDeleteOnce = false
	}
	m.mu.Unlock()
	if fail {
		return errors.New("transient delete error")
	}
	return m.BlobStore.(objectstore.Deleter).Delete(ctx, key)
}

func (m *multipartTestStore) activeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.activeUploads)
}

func TestArchiverMultipartPublishAndCrashCleanup(t *testing.T) {
	ctx := context.Background()
	server, _ := newSQLiteSource(t, "multipack")
	cfg := baseConfig(server.URL)
	a, _ := newSQLiteArchiver(t, cfg)
	mpStore := newMultipartTestStore(a.Store, 1) // every payload triggers multipart path
	a.Store = mpStore

	// 1. Simulate crash after RecordMultipartUpload + part upload: upload stays active.
	mpStore.crashAfterRec = true
	if res, err := a.RunPass(ctx, testNow); err == nil || res.CommittedWindows != 0 {
		t.Fatalf("crashed multipart attempt committed: %+v %v", res, err)
	}
	if mpStore.activeCount() != 1 {
		t.Fatalf("expected 1 abandoned active multipart upload, got %d", mpStore.activeCount())
	}

	// 2. Retry succeeds with fresh attempt keys, reads back and verifies, and consumes ledger rows.
	mpStore.crashAfterRec = false
	retry := &Archiver{Store: mpStore, Catalog: a.Catalog, Config: cfg}
	if res, err := retry.RunPass(ctx, testNow); err != nil || res.CommittedWindows != 1 {
		t.Fatalf("multipart retry failed: %+v %v", res, err)
	}
	if rows := requireReadablePublication(t, retry, cfg, "7:3"); rows == 0 {
		t.Fatal("published multipart window not readable")
	}

	// 3. GC claims the crashed attempt's keys, aborts its multipart upload, deletes any orphan, and forgets them.
	time.Sleep(5 * time.Millisecond)
	collector := &Collector{Store: mpStore, Catalog: a.Catalog, MinAge: time.Millisecond}
	got, err := collector.RunPass(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.Aborted != 1 || got.Deleted != 2 || mpStore.activeCount() != 0 {
		t.Fatalf("crash cleanup result=%+v active=%d", got, mpStore.activeCount())
	}
	counts, err := a.Catalog.UnpublishedObjects(ctx)
	if err != nil || counts != (catalog.UnpublishedObjectCounts{}) {
		t.Fatalf("ledger not empty after GC: %+v %v", counts, err)
	}
}

func TestCollectorDefersAbortAndDeleteFailuresIdempotently(t *testing.T) {
	ctx := context.Background()
	server, _ := newSQLiteSource(t, "multipack")
	cfg := baseConfig(server.URL)
	a, _ := newSQLiteArchiver(t, cfg)
	mpStore := newMultipartTestStore(a.Store, 1)
	mpStore.crashAfterRec = true
	a.Store = mpStore
	if _, err := a.RunPass(ctx, testNow); err == nil {
		t.Fatal("expected crash failure")
	}
	time.Sleep(5 * time.Millisecond)

	// Abort fails once -> key is deferred, active upload remains, not forgotten.
	mpStore.failAbortOnce = true
	c := &Collector{Store: mpStore, Catalog: a.Catalog, MinAge: time.Millisecond}
	if res, err := c.RunPass(ctx); err == nil || res.Aborted != 0 || mpStore.activeCount() != 1 {
		t.Fatalf("abort failure pass: %+v %v active=%d", res, err, mpStore.activeCount())
	}

	// Next pass: Abort succeeds, Delete fails once -> key stays claimed with upload_id.
	mpStore.failDeleteOnce = true
	if res, err := c.RunPass(ctx); err == nil || res.Aborted != 1 || mpStore.activeCount() != 0 {
		t.Fatalf("delete failure pass: %+v %v active=%d", res, err, mpStore.activeCount())
	}

	// Final pass: idempotent Abort (already aborted) + Delete succeed -> forgotten.
	if res, err := c.RunPass(ctx); err != nil || res.Aborted != 1 || res.Deleted != 1 {
		t.Fatalf("final recovery pass: %+v %v", res, err)
	}
	counts, err := a.Catalog.UnpublishedObjects(ctx)
	if err != nil || counts != (catalog.UnpublishedObjectCounts{}) {
		t.Fatalf("ledger not empty: %+v %v", counts, err)
	}
}

func TestCollectorClaimBeforeRecordMultipartUploadAbortsAttempt(t *testing.T) {
	ctx := context.Background()
	server, _ := newSQLiteSource(t, "multipack")
	cfg := baseConfig(server.URL)
	a, _ := newSQLiteArchiver(t, cfg)
	mpStore := newMultipartTestStore(a.Store, 1)
	collector := &Collector{Store: mpStore, Catalog: a.Catalog, MinAge: time.Millisecond}
	var raced bool
	mpStore.onRecordAttempt = func(rctx context.Context, _ string, _ string) {
		if raced {
			return
		}
		raced = true
		time.Sleep(5 * time.Millisecond)
		if _, err := collector.RunPass(rctx); err != nil {
			t.Errorf("racing GC pass: %v", err)
		}
	}
	a.Store = mpStore
	if _, err := a.RunPass(ctx, testNow); !errors.Is(err, catalog.ErrUnrecordedObject) {
		t.Fatalf("expected ErrUnrecordedObject on racing claim, got %v", err)
	}
	if mpStore.activeCount() != 0 {
		t.Fatalf("raced attempt did not abort its multipart upload: active=%d", mpStore.activeCount())
	}
}
