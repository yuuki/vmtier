package indexdisk

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestRestrictiveUmask(t *testing.T) {
	// Keep the process-wide umask isolated from other tests.
	if os.Getenv("VMTIER_TEST_UMASK") == "" {
		exe, err := os.Executable()
		check(t, err)
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestRestrictiveUmask$")
		cmd.Env = append(os.Environ(), "VMTIER_TEST_UMASK=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return
	}
	dir := directory(t)
	oldMask := unix.Umask(0477)
	defer unix.Umask(oldMask)
	s := openStore(t, dir, 1<<20, 1)
	data := []byte("index")
	k := key(t, scope(), "index", data)
	put(t, s, k, data)
	check(t, s.Close())
	s = openStore(t, dir, 1<<20, 1)
	_, err := s.Get(k)
	check(t, err)
}

func TestCanceledRecoveryDoesNotInitialize(t *testing.T) {
	dir := directory(t)
	f, err := lockDirectory(dir)
	check(t, err)
	defer f.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := Store{dir: f}
	if err = s.recover(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("recovery returned %v", err)
	}
	if _, err = os.Stat(filepath.Join(dir, marker)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created marker after cancellation", err)
	}
}

func TestCanceledRecoveryLeavesTemporary(t *testing.T) {
	dir := directory(t)
	s := openStore(t, dir, 1<<20, 1)
	tmp := key(t, scope(), "index", []byte("x")).name + ".tmp"
	path := filepath.Join(dir, tmp)
	check(t, os.WriteFile(path, []byte("partial"), 0600))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.restore(ctx, tmp, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("restore returned %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("removed temporary after cancellation", err)
	}
}

func TestUnsafeFileIsNotRemoved(t *testing.T) {
	for _, read := range []bool{true, false} {
		dir := directory(t)
		s := openStore(t, dir, 1<<20, 1)
		data := []byte("index")
		k := key(t, scope(), "index", data)
		put(t, s, k, data)
		file := filepath.Join(dir, k.name)
		check(t, os.Chmod(file, 0644))
		if read {
			if got, err := s.Get(k); err == nil || got != nil {
				t.Fatal("accepted unsafe file")
			}
		}
		if ok, _ := s.Put(key(t, scope(), "second", data), data); ok {
			t.Error("evicted unsafe file")
		}
		var stats Stats
		s.snapshot(&stats)
		if stats.Evictions != 0 || stats.EvictionReasons != (EvictionStats{}) {
			t.Fatalf("counted failed removal: %+v", stats)
		}
		if _, err := os.Stat(file); err != nil {
			t.Error("removed unsafe file", err)
		}
	}
}

func TestFrozenReservationRestoresVictims(t *testing.T) {
	s := openStore(t, directory(t), 1<<20, 2)
	data := []byte("index")
	a, b := key(t, scope(), "a", data), key(t, scope(), "b", data)
	put(t, s, a, data)
	put(t, s, b, data)
	victims, ok := s.plan("new", s.limit)
	if !ok || len(victims) != 2 {
		t.Fatal("expected two victims")
	}
	// A concurrent failed invalidation froze writes after planning.
	s.frozen = true
	pending, err := s.reserve("new", s.limit, victims)
	check(t, err)
	if pending != nil {
		t.Fatal("reserved after freeze")
	}
	for _, k := range []Key{a, b} {
		_, err = s.Get(k)
		check(t, err)
	}
}
