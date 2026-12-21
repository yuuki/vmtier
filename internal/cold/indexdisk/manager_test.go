package indexdisk

import (
	"context"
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
func (*delayedStore) resident(Key) bool               { return true }
func (*delayedStore) snapshot(*Stats)                 {}
func (*delayedStore) Close() error                    { return nil }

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
