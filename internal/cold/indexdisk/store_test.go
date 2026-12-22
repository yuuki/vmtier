package indexdisk

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func directory(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	check(t, os.Chmod(dir, 0700))
	return dir
}
func openStore(t *testing.T, dir string, limit int64, count int) *Store {
	t.Helper()
	s, err := Open(t.Context(), dir, limit, count)
	check(t, err)
	t.Cleanup(func() { check(t, s.Close()) })
	return s
}
func scope() Scope {
	return Scope{StoreType: "s3", Bucket: "bucket", CatalogID: "catalog", Tenant: "0:1", SourceID: "source", Generation: 1, Format: 1}
}
func key(t *testing.T, sc Scope, obj string, data []byte) Key {
	t.Helper()
	k, err := sc.Key(obj, int64(len(data)), fmt.Sprintf("%x", sha256.Sum256(data)))
	check(t, err)
	return k
}
func put(t *testing.T, s *Store, k Key, b []byte) {
	t.Helper()
	ok, err := s.Put(k, b)
	check(t, err)
	if !ok {
		t.Fatal("unexpected dropped fill")
	}
}

func TestRestartAndIdentity(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 4)
	b := []byte("immutable")
	k := key(t, scope(), "p/index", b)
	put(t, s, k, b)
	if _, err := Open(t.Context(), dir, 1<<20, 4); err == nil {
		t.Fatal("second lock granted")
	}
	check(t, s.Close())
	tmp := filepath.Join(dir, k.String()+".tmp")
	check(t, os.WriteFile(tmp, []byte("partial"), 0600))
	s = openStore(t, dir, 1<<20, 4)
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("abandoned temporary survived", err)
	}
	got, err := s.Get(k)
	check(t, err)
	if !bytes.Equal(got, b) {
		t.Fatal("restart lost verified bytes")
	}
	for _, change := range []func(*Scope){
		func(s *Scope) { s.CatalogID += "2" }, func(s *Scope) { s.Generation++ },
		func(s *Scope) { s.Tenant += "1" }, func(s *Scope) { s.SourceID += "1" },
		func(s *Scope) { s.Bucket += "2" }, func(s *Scope) { s.Format++ },
	} {
		sc := scope()
		change(&sc)
		if _, err = s.Get(key(t, sc, "p/index", b)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("scope collision", sc, err)
		}
	}
}

func TestCorruption(t *testing.T) {
	dir := directory(t)
	b := []byte("right")
	k := key(t, scope(), "index", b)
	s := openStore(t, dir, 1<<20, 1)
	if ok, err := s.Put(k, []byte("wrong")); ok || !errors.Is(err, ErrCorrupt) {
		t.Fatal(ok, err)
	}
	for _, bad := range []string{"wrong", "r", "right!"} {
		put(t, s, k, b)
		check(t, s.Close())
		check(t, os.WriteFile(filepath.Join(dir, k.name), []byte(bad), 0600))
		s = openStore(t, dir, 1<<20, 1)
		if got, err := s.Get(k); got != nil || !errors.Is(err, ErrCorrupt) {
			t.Fatal("unverified bytes", got, err)
		}
		if s.used != 0 || len(s.entries) != 0 {
			t.Fatal("failed to invalidate")
		}
	}
}

func TestEvictionAndShrink(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 2)
	data := []byte("x")
	a, b, c := key(t, scope(), "a", data), key(t, scope(), "b", data), key(t, scope(), "c", data)
	put(t, s, a, data)
	put(t, s, b, data)
	_, err := s.Get(a)
	check(t, err)
	put(t, s, c, data)
	if _, err = s.Get(b); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("LRU victim retained")
	}
	if _, err = s.Get(a); err != nil {
		t.Fatal(err)
	}
	check(t, s.Close())
	s = openStore(t, dir, s.unit*2, 4)
	s.entries[a.name].pins++
	big := make([]byte, s.unit+1)
	if ok, err := s.Put(key(t, scope(), "big", big), big); ok || err != nil || len(s.entries) != 2 {
		t.Fatal("partial eviction", ok, err)
	}
	s.entries[a.name].pins--
	put(t, s, key(t, scope(), "big", big), big)
	if s.used != 2*s.unit || len(s.entries) != 1 {
		t.Fatal(s.used, len(s.entries))
	}
	check(t, s.Close())
	s = openStore(t, dir, s.unit, 4)
	if s.used != 0 {
		t.Fatal("oversized restored file")
	}
}

func TestRefuseUnsafeDirectory(t *testing.T) {
	dir := directory(t)
	path := filepath.Join(dir, "unrelated")
	check(t, os.WriteFile(path, []byte("keep"), 0600))
	if _, err := Open(t.Context(), dir, 4096, 1); !errors.Is(err, errUnsafe) {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(directory(t), "link")
	check(t, os.Symlink(directory(t), link))
	if _, err := Open(t.Context(), link, 4096, 1); err == nil {
		t.Fatal("followed symlink")
	}
}

func TestConcurrentAccess(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 3)
	var wg sync.WaitGroup
	for i := range 12 {
		b := []byte{byte(i % 5)}
		k := key(t, scope(), "index", b)
		wg.Go(func() {
			for range 100 {
				if _, err := s.Put(k, b); err != nil {
					t.Error(err)
					return
				}
				got, err := s.Get(k)
				if !errors.Is(err, os.ErrNotExist) && (err != nil || !bytes.Equal(got, b)) {
					t.Error(err, got)
					return
				}
			}
		})
	}
	wg.Wait()
	if s.used != int64(len(s.entries))*s.unit || len(s.entries) > 3 {
		t.Fatal("accounting mismatch")
	}
}

func TestRecoveryRejectsMixedDirectoryBeforeCleanup(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 1)
	check(t, s.Close())
	tmp := filepath.Join(dir, key(t, scope(), "index", []byte("x")).name+".tmp")
	check(t, os.WriteFile(tmp, []byte("partial"), 0600))
	check(t, os.WriteFile(filepath.Join(dir, "other"), []byte("keep"), 0600))
	if _, err := Open(t.Context(), dir, 4096, 1); !errors.Is(err, errUnsafe) {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); err != nil {
		t.Fatal(err)
	}
}

func TestFailedPublishReleasesReservation(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 1)
	data := []byte("index")
	k := key(t, scope(), "index", data)
	// A directory at the destination forces rename to fail after writing.
	check(t, os.Mkdir(filepath.Join(dir, k.name), 0700))
	if ok, err := s.Put(k, data); ok || err == nil {
		t.Fatal("unexpected success")
	}
	if s.used != 0 || len(s.entries) != 0 {
		t.Fatal("leaked reservation")
	}
	if _, err := os.Stat(filepath.Join(dir, k.name+".tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	put(t, s, key(t, scope(), "other", data), data)
}

func TestCloseDrainsWriter(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 1)
	data := []byte("index")
	k := key(t, scope(), "index", data)
	// Hold the metadata lock until Put has entered the lifecycle read section.
	s.mu.Lock()
	done := make(chan error, 1)
	go func() { _, err := s.Put(k, data); done <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for s.life.TryLock() {
		s.life.Unlock()
		if time.Now().After(deadline) {
			s.mu.Unlock()
			t.Fatal("writer failed to start")
		}
		runtime.Gosched()
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	for s.life.TryRLock() {
		s.life.RUnlock()
		if time.Now().After(deadline) {
			s.mu.Unlock()
			t.Fatal("close failed to start")
		}
		runtime.Gosched()
	}
	_, err := Open(t.Context(), dir, 1<<20, 1)
	s.mu.Unlock()
	if err == nil {
		t.Fatal("lock released before writer drained")
	}
	check(t, <-done)
	check(t, <-closed)
	if _, err = s.Get(k); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	reopened := openStore(t, dir, 1<<20, 1)
	_, err = reopened.Get(k)
	check(t, err)
}

func TestEvictionPressure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
		want  EvictionStats
	}{
		{"bytes", 3, EvictionStats{BytesOnly: 2}},
		{"both then bytes", 2, EvictionStats{Both: 1, BytesOnly: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openStore(t, directory(t), 1<<20, tc.count)
			s.limit = 2 * s.unit
			for _, name := range []string{"a", "b"} {
				put(t, s, key(t, scope(), name, []byte(name)), []byte(name))
			}
			data := make([]byte, s.unit+1)
			put(t, s, key(t, scope(), "large", data), data)
			var got Stats
			s.snapshot(&got)
			want := tc.want
			want.ChargedBytes = uint64(2 * s.unit)
			if got.Evictions != 2 || got.EvictionReasons != want {
				t.Fatalf("got %+v, want two evictions %+v", got, want)
			}
		})
	}
}
