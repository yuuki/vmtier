package indexdisk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

type delayedStore struct {
	delay  time.Duration
	writes chan struct{}
}

func (s *delayedStore) Get(Key) ([]byte, error) {
	time.Sleep(s.delay)
	return []byte("index"), nil
}
func (s *delayedStore) Put(Key, []byte) (bool, error) { <-s.writes; return true, nil }
func (s *delayedStore) pin(k Key) func() ([]byte, error) {
	return func() ([]byte, error) { return s.Get(k) }
}
func (*delayedStore) canFill(Key) bool { return true }
func (*delayedStore) holds(Key) bool   { return true }
func (*delayedStore) snapshot(*Stats)  {}
func (*delayedStore) Close() error     { return nil }

func fakeManager(t *testing.T, delay time.Duration) (*Manager, *delayedStore, Key) {
	s := &delayedStore{delay: delay, writes: make(chan struct{})}
	m := &Manager{store: s, ctx: t.Context(), cfg: Config{MaxIO: 3, MaxFills: 2, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 100, QueryWaitMS: 500}}
	return m, s, key(t, scope(), "index", []byte("index"))
}

func probe(m *Manager, k Key, b *time.Duration) []byte {
	g := new(Waiters)
	leave := g.Join(m.ctx, b)
	defer leave()
	return m.Probe(m.ctx, k, g)
}

func TestCumulativeDiskBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, 80*time.Millisecond)
		start := time.Now()
		b := m.Budget()
		for i := range 400 {
			if (probe(m, k, &b) != nil) != (i < 6) {
				t.Fatal("unexpected hit status", i)
			}
		}
		if time.Since(start) != m.Budget() || b != 0 || m.Stats().Timeouts != 0 {
			t.Fatal(time.Since(start), b, m.Stats())
		}
		m.jobs.Wait()
		if m.Stats().Hits != 6 || m.Stats().Buffers != 0 {
			t.Fatal(m.Stats())
		}
	})
}

// End is the end of the disk wait, and the time while the wait goes on.
func TestWaitersEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, 80*time.Millisecond)
		g, b := new(Waiters), m.Budget()
		leave := g.Join(t.Context(), &b)
		if !g.End().Equal(time.Now()) {
			t.Error(g.End())
		}
		if m.Probe(t.Context(), k, g) == nil {
			t.Fatal("no hit")
		}
		end := time.Now()
		time.Sleep(time.Second)
		if !g.End().Equal(end) {
			t.Errorf("%v, want %v", g.End(), end)
		}
		leave()
		m.jobs.Wait()
	})
}

// A cache may hold an index until its recovery ended, and one that failed or closed
// holds none.
func TestMayHoldDuringRecovery(t *testing.T) {
	k := key(t, scope(), "index", []byte("index"))
	ctx, cancel := context.WithCancel(t.Context())
	m := &Manager{ctx: ctx, done: make(chan struct{})}
	if !m.MayHold(k) {
		t.Error("a cache that recovers holds nothing")
	}
	cancel()
	if m.MayHold(k) {
		t.Error("a canceled cache holds an index")
	}
	m = &Manager{ctx: t.Context(), done: make(chan struct{})}
	close(m.done)
	if m.MayHold(k) {
		t.Error("a failed cache holds an index")
	}
}

func TestProbeHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, 80*time.Millisecond)
		g := new(Waiters)
		first := m.Budget()
		leave := g.Join(t.Context(), &first)
		result := make(chan []byte, 1)
		go func() { result <- m.Probe(t.Context(), k, g) }()
		synctest.Wait()
		time.Sleep(20 * time.Millisecond)
		var zero time.Duration
		follower := g.Join(t.Context(), &zero)
		if <-result != nil {
			t.Fatal("late probe accepted")
		}
		leave()
		follower()
		if first != 480*time.Millisecond || m.Stats().Jobs != 1 || m.Stats().Buffers != k.size {
			t.Fatal(first, m.Stats())
		}
		m.jobs.Wait()
		if m.Stats().Hits != 0 || m.Stats().Jobs != 0 {
			t.Fatal(m.Stats())
		}
	})
}

func TestCanceledFollowerDoesNotCutShortProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, 80*time.Millisecond)
		g := new(Waiters)
		b := m.Budget()
		leave := g.Join(t.Context(), &b)
		short := 10 * time.Millisecond
		ctx, cancel := context.WithCancel(t.Context())
		detach := g.Join(ctx, &short)
		result := make(chan []byte, 1)
		go func() { result <- m.Probe(t.Context(), k, g) }()
		synctest.Wait()
		time.Sleep(5 * time.Millisecond)
		cancel()
		detach()
		if string(<-result) != "index" {
			t.Fatal("live waiter lost its hit")
		}
		leave()
		if short != 5*time.Millisecond || b != 420*time.Millisecond {
			t.Fatal(short, b)
		}
	})
}

func TestProbeCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s, k := fakeManager(t, time.Minute)
		b := m.Budget()
		if probe(m, k, &b) != nil || m.Stats().Timeouts != 1 || m.Stats().Active {
			t.Fatal(m.Stats())
		}
		if probe(m, k, &b) != nil || m.Stats().Jobs != 1 {
			t.Fatal("cooldown bypass failed")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait() // The stalled worker has consumed the original delay.
		s.delay = time.Millisecond
		if probe(m, k, &b) == nil || !m.Stats().Active {
			t.Fatal(m.Stats())
		}
		m.jobs.Wait()
		if stats := m.Stats(); stats.Recoveries != 1 || stats.Hits != 1 || stats.Trials != 1 || stats.Buffers != 0 {
			t.Fatal(stats)
		}
	})
}

func TestFillKeepsReadCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s, k := fakeManager(t, time.Millisecond)
		m.cfg.MaxBufferBytes = 32 << 20
		data := make([]byte, maxIndex)
		m.Fill(key(t, scope(), "big", data), data)
		m.Fill(k, []byte("index"))
		synctest.Wait()
		b := m.Budget()
		if string(probe(m, k, &b)) != "index" || m.Stats().Dropped != 1 {
			t.Fatal(m.Stats())
		}
		close(s.writes)
		m.jobs.Wait()
		if m.Stats().Buffers != 0 {
			t.Fatal("buffer leak")
		}
	})
}

func TestCanceledLastWaiterAtHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, time.Second)
		group := new(Waiters)
		b := m.Budget()
		caller, cancelCaller := context.WithCancel(t.Context())
		flight, cancelFlight := context.WithCancel(t.Context())
		leave := group.Join(caller, &b)
		returned := make(chan struct{})
		go func() {
			m.Probe(flight, k, group)
			close(returned)
		}()
		synctest.Wait()
		cancelCaller()
		time.Sleep(110 * time.Millisecond)
		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("handed off to source without a live waiter")
		default:
		}
		cancelFlight()
		leave()
		<-returned
		m.jobs.Wait()
		if stats := m.Stats(); stats.Hits != 0 || stats.Jobs != 0 {
			t.Fatal(stats)
		}
	})
}

func TestTrialFillWatchdog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s, k := fakeManager(t, time.Millisecond)
		m.retry = time.Now()
		m.Fill(k, []byte("index"))
		synctest.Wait()
		time.Sleep(31 * time.Second)
		if stats := m.Stats(); stats.Jobs != 1 || stats.Timeouts != 1 || stats.Active {
			t.Fatal(stats)
		}
		time.Sleep(30 * time.Second)
		budget := m.Budget()
		if probe(m, k, &budget) == nil {
			t.Fatal("trial probe failed")
		}
		close(s.writes)
		m.jobs.Wait()
		if stats := m.Stats(); !stats.Active || stats.Recoveries != 1 || stats.Buffers != 0 {
			t.Fatal(stats)
		}
	})
}

func TestPinOnAdmission(t *testing.T) {
	s := openStore(t, directory(t), 1<<20, 1)
	m, _, k := fakeManager(t, 0)
	m.store = s
	put(t, s, k, []byte("index"))
	j := m.admit(k, false)
	if j == nil {
		t.Fatal("read refused")
	}
	defer j.release()
	data := []byte("other")
	if ok, err := s.Put(key(t, scope(), "other", data), data); ok || err != nil {
		t.Errorf("evicted admitted read: %t %v", ok, err)
	}
	got, err := j.read()
	if err != nil || string(got) != "index" {
		t.Fatalf("admitted read lost: %q %v", got, err)
	}
	put(t, s, key(t, scope(), "other", data), data)
}

func TestSkipIneligibleFill(t *testing.T) {
	s := openStore(t, directory(t), 1<<20, 1)
	m, _, k := fakeManager(t, 0)
	m.store = s
	put(t, s, k, []byte("index"))
	if j := m.admit(k, true); j != nil {
		j.release()
		t.Error("admitted resident key")
	}
	if j := m.admit(key(t, scope(), "large", make([]byte, 2<<20)), true); j != nil {
		j.release()
		t.Error("admitted oversized fill")
	}
	s.frozen = true
	if j := m.admit(key(t, scope(), "other", []byte("other")), true); j != nil {
		j.release()
		t.Error("admitted frozen fill")
	}
}

func TestTerminalRecoveryStats(t *testing.T) {
	dir := directory(t)
	if err := os.WriteFile(filepath.Join(dir, "unknown"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	m, err := Start(t.Context(), Config{Dir: dir, MaxBytes: 4096, MaxEntries: 2, MaxIO: 2, MaxFills: 1, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 50, QueryWaitMS: 100, Eviction: "lru"})
	check(t, err)
	defer m.Close()
	select {
	case <-m.done:
	case <-time.After(time.Second):
		t.Fatal("unsafe directory should stop recovery")
	}
	before := m.Stats()
	m.started = m.started.Add(-time.Minute)
	after := m.Stats()
	if after.Stalled || after.Recovery != before.Recovery || after.Active || after.Errors != 1 {
		t.Fatal(before, after)
	}
}

func TestPendingProbeReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, 0)
		j := m.admit(k, false)
		ch := make(chan result)
		done := make(chan struct{})
		go j.deliver(ch, done)
		<-ch
		synctest.Wait()
		pending := m.Stats()
		close(done)
		m.jobs.Wait()
		if after := m.Stats(); pending.Jobs != 1 || pending.Buffers != k.size || after.Jobs != 0 || after.Buffers != 0 {
			t.Fatal(pending, after)
		}
	})
}

func TestLateTrialFillCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, k := fakeManager(t, 0)
		m.retry = time.Now()
		j := m.admit(k, true)
		time.Sleep(31 * time.Second)
		j.finish(true, false, nil)
		j.release()
		if stats := m.Stats(); stats.Active || stats.Timeouts != 1 || stats.Recoveries != 0 {
			t.Fatal(stats)
		}
	})
}

func TestDuplicateFill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s, k := fakeManager(t, 0)
		m.Fill(k, []byte("index"))
		m.Fill(k, []byte("index"))
		synctest.Wait()
		pending := m.Stats()
		close(s.writes)
		m.jobs.Wait()
		m.Fill(k, []byte("index"))
		m.jobs.Wait()
		if after := m.Stats(); pending.Fills != 1 || pending.Dropped != 1 || after.WrittenBytes != uint64(2*k.size) {
			t.Fatal(pending, after)
		}
	})
}

func TestRecoveryBackoffStats(t *testing.T) {
	dir := filepath.Join(directory(t), "missing")
	synctest.Test(t, func(t *testing.T) {
		m, err := Start(t.Context(), Config{Dir: dir, MaxBytes: 4096, MaxEntries: 2, MaxIO: 2, MaxFills: 1, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 50, QueryWaitMS: 100, Eviction: "lru"})
		check(t, err)
		defer m.Close()
		synctest.Wait()
		time.Sleep(65 * time.Second)
		synctest.Wait()
		if stats := m.Stats(); stats.Stalled || stats.Active || stats.Retries != 1 || stats.Errors != 2 {
			t.Fatal(stats)
		}
		check(t, os.Mkdir(dir, 0700))
		time.Sleep(26 * time.Second)
		synctest.Wait()
		if stats := m.Stats(); !stats.Active || stats.Stalled || stats.Retries != 2 {
			t.Fatal(stats)
		}
	})
}

func TestCacheIOErrorAccounting(t *testing.T) {
	m, _, k := fakeManager(t, 0)
	read := job{m: m, key: k}
	read.finish(false, false, os.ErrNotExist)
	read.finish(false, false, errors.Join(ErrCorrupt, nil))
	if d := m.Stats(); d.Errors != 0 || d.Misses != 2 || d.Corruptions != 1 {
		t.Fatal(d)
	}
	read.finish(false, false, errors.Join(ErrCorrupt, os.ErrPermission))
	if d := m.Stats(); d.Errors != 1 || d.Misses != 3 || d.Corruptions != 2 {
		t.Fatal(d)
	}
	write := job{m: m, key: k, fill: true}
	write.finish(false, false, errors.Join(os.ErrNotExist, os.ErrNotExist))
	if d := m.Stats(); d.Errors != 2 || d.Dropped != 1 {
		t.Fatal(d)
	}
}
