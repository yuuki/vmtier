package indexdisk

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Config is optional. A configured cache has no implicit resource limits.
type Config struct {
	Dir            string `json:"dir"`
	MaxBytes       int64  `json:"max_bytes"`
	MaxEntries     int    `json:"max_entries"`
	MaxIO          int    `json:"max_io"`
	MaxFills       int    `json:"max_fills"`
	MaxBufferBytes int64  `json:"max_buffer_bytes"`
	ReadTimeoutMS  int    `json:"read_timeout_ms"`
	QueryWaitMS    int    `json:"query_wait_ms"`
	Eviction       string `json:"eviction"`
}

func (c Config) Validate() error {
	if !filepath.IsAbs(c.Dir) || filepath.Clean(c.Dir) != c.Dir || c.Dir == "/" || c.Eviction != "lru" {
		return errors.New("disk_cache requires a dedicated absolute dir and lru eviction")
	}
	if c.MaxBytes <= 0 || c.MaxEntries <= 0 || c.MaxEntries > 1_000_000 || c.MaxIO > 16 || c.MaxFills <= 0 || c.MaxFills >= c.MaxIO || c.MaxBufferBytes < 32<<20 || c.MaxBufferBytes > 256<<20 {
		return errors.New("invalid disk_cache capacity or worker limits")
	}
	if c.ReadTimeoutMS < 1 || c.ReadTimeoutMS > 1000 || c.QueryWaitMS < 1 || c.QueryWaitMS > 5000 {
		return errors.New("invalid disk_cache time limits")
	}
	return nil
}

type Stats struct {
	EntryLimit, JobLimit, FillLimit         int
	BufferLimit                             int64
	EvictionReasons                         EvictionStats
	SuccessfulFills                         uint64
	Active, Stalled, Frozen                 bool
	Jobs, Fills, Entries                    int
	Buffers, Used, Reserved, Limit          int64
	Hits, Misses, Bypasses, Timeouts        uint64
	Exhausted, Dropped, Errors, Corruptions uint64
	Evictions, ReadBytes, WrittenBytes      uint64
	Trials, Recoveries, Retries, Batches    uint64
	Wait, Recovery                          time.Duration
}

type backend interface {
	pin(Key) func() ([]byte, error)
	Put(Key, []byte) (bool, error)
	Close() error
	canFill(Key) bool
	holds(Key) bool
	snapshot(*Stats)
}

func (s *Store) canFill(k Key) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.frozen && s.entries[k.name] == nil && s.cost(k.size) <= s.limit
}

func (s *Store) holds(k Key) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.entries[k.name] != nil
}

func (s *Store) snapshot(out *Stats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out.Entries = len(s.entries)
	out.Used = s.used
	out.Reserved = s.reserved
	out.EvictionReasons = s.evictions
	out.Evictions = s.evictions.BytesOnly + s.evictions.EntriesOnly + s.evictions.Both
	out.Frozen = s.frozen
}

// Manager owns worker lifetimes independently of the RPC and shared flight.
// Never hold mu over a filesystem call or wait for a worker while admitting.
type Manager struct {
	cfg        Config
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	mu         sync.Mutex
	store      backend
	jobs       sync.WaitGroup
	pending    map[string]bool
	scanning   bool
	stats      Stats
	started    time.Time
	progress   time.Time
	generation uint64
	retry      time.Time
	trial      bool
}

func Start(parent context.Context, c Config) (*Manager, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	m := &Manager{cfg: c, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go m.run()
	return m, nil
}

func (m *Manager) batchDone() {
	m.mu.Lock()
	m.stats.Batches++
	m.progress = time.Now()
	m.mu.Unlock()
}

func (m *Manager) run() {
	defer close(m.done)
	s := m.initialize()
	if s == nil {
		return
	}
	m.mu.Lock()
	m.store = s
	m.mu.Unlock()
	<-m.ctx.Done()
	// Serialize the final Add with Wait. No admission after cancellation.
	m.mu.Lock()
	m.store = nil
	m.mu.Unlock()
	m.jobs.Wait()
	if err := s.Close(); err != nil {
		slog.Warn("closing disk cache", "error", err)
	}
}

func (m *Manager) initialize() *Store {
	delay := 30 * time.Second
	var dir *os.File
	for m.ctx.Err() == nil {
		m.mu.Lock()
		m.scanning = true
		m.started = time.Now()
		m.mu.Unlock()
		var err error
		var s *Store
		if dir == nil {
			dir, err = lockDirectory(m.cfg.Dir)
		}
		if err == nil {
			s, err = recoverLocked(m.ctx, dir, m.cfg.MaxBytes, m.cfg.MaxEntries, m.batchDone)
		}
		m.mu.Lock()
		m.scanning = false
		m.stats.Recovery = time.Since(m.started)
		m.mu.Unlock()
		if err == nil {
			return s
		}
		if m.ctx.Err() != nil {
			break
		}
		m.mu.Lock()
		m.stats.Errors++
		m.mu.Unlock()
		slog.Warn("disk cache unavailable, bypassing", "error", err)
		if errors.Is(err, errUnsafe) {
			break
		}
		select {
		case <-m.ctx.Done():
			continue
		case <-time.After(delay):
			m.mu.Lock()
			m.stats.Retries++
			m.mu.Unlock()
			delay = min(2*delay, 5*time.Minute)
		}
	}
	if dir != nil {
		_ = dir.Close()
	}
	return nil
}

// Close leaves ownership with the draining goroutine on timeout.
func (m *Manager) Close() {
	m.cancel()
	select {
	case <-m.done:
	case <-time.After(10 * time.Second):
		slog.Warn("disk cache still draining, retaining directory lock")
	}
}

func (m *Manager) Budget() time.Duration { return time.Duration(m.cfg.QueryWaitMS) * time.Millisecond }

// MayHold reports whether a read of an index may need no request: the cache has the
// index, or it is still recovering and does not know its entries.
func (m *Manager) MayHold(k Key) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.store != nil {
		return m.store.holds(k)
	}
	select {
	case <-m.done:
		return false
	default:
		return m.ctx.Err() == nil
	}
}

func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.stats
	out.Limit = m.cfg.MaxBytes
	out.EntryLimit = m.cfg.MaxEntries
	out.JobLimit = m.cfg.MaxIO
	out.FillLimit = m.cfg.MaxFills
	out.BufferLimit = m.cfg.MaxBufferBytes
	if m.store != nil {
		out.Active = m.retry.IsZero() && m.ctx.Err() == nil
		m.store.snapshot(&out)
	} else if m.scanning {
		out.Recovery = time.Since(m.started)
		out.Stalled = time.Since(later(m.started, m.progress)) >= 30*time.Second
	}
	return out
}

type job struct {
	m          *Manager
	store      backend
	generation uint64
	trial      bool
	key        Key
	fill       bool
	read       func() ([]byte, error)
	deadline   time.Time
}

func (m *Manager) admit(k Key, fill bool) *job {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.store == nil || m.ctx.Err() != nil || m.trial || time.Now().Before(m.retry) || m.stats.Jobs >= m.cfg.MaxIO {
		if !fill {
			m.stats.Bypasses++
		}
		return nil
	}
	limit := m.cfg.MaxBufferBytes
	if fill {
		if m.stats.Fills >= m.cfg.MaxFills {
			return nil
		}
		limit -= maxIndex
	}
	if k.size <= 0 || k.size > limit-m.stats.Buffers {
		if !fill {
			m.stats.Bypasses++
		}
		return nil
	}
	j := &job{m: m, store: m.store, generation: m.generation, key: k, fill: fill, trial: !m.retry.IsZero()}
	if fill {
		if !m.reserveFill(k) {
			return nil
		}
		if j.trial {
			j.deadline = time.Now().Add(30 * time.Second)
		}
	} else {
		j.read = m.store.pin(k)
		if j.read == nil {
			m.stats.Misses++
			return nil
		}
	}
	m.trial = j.trial
	if m.trial {
		m.stats.Trials++
	}
	m.jobs.Add(1)
	m.stats.Jobs++
	if fill {
		m.stats.Fills++
	}
	m.stats.Buffers += k.size
	return j
}

// Called under m.mu before copying the payload. Store.plan rechecks
// eligibility under the writer lock before it evicts anything.
func (m *Manager) reserveFill(k Key) bool {
	if m.pending[k.name] || !m.store.canFill(k) {
		return false
	}
	if m.pending == nil {
		m.pending = make(map[string]bool)
	}
	m.pending[k.name] = true
	return true
}

func (j *job) release() {
	m := j.m
	m.mu.Lock()
	m.stats.Jobs--
	if j.fill {
		delete(m.pending, j.key.name)
		m.stats.Fills--
	}
	m.stats.Buffers -= j.key.size
	m.mu.Unlock()
	m.jobs.Done()
}

// A missing read is a miss, but a missing file during publication is
// an I/O failure. A corrupt read can also carry a failed cleanup.
func cacheIOError(err error, fill bool) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if cacheIOError(cause, fill) {
				return true
			}
		}
		return false
	}
	return err != nil && !errors.Is(err, ErrCorrupt) && (fill || !errors.Is(err, os.ErrNotExist))
}

// An old completion may release resources, but cannot reopen a newer circuit.
func (j *job) finish(success, timeout bool, err error) {
	m := j.m
	m.mu.Lock()
	defer m.mu.Unlock()
	// A delayed watchdog callback can lose the race with Timer.Stop.
	if j.fill && j.trial && !time.Now().Before(j.deadline) {
		timeout = true
	}
	if timeout {
		m.stats.Timeouts++
	}
	corrupt := errors.Is(err, ErrCorrupt)
	trialIOFailure := err != nil && !corrupt && !errors.Is(err, os.ErrNotExist)
	if corrupt {
		m.stats.Corruptions++
	}
	if cacheIOError(err, j.fill) {
		m.stats.Errors++
	}
	if success {
		if j.fill {
			m.stats.SuccessfulFills++
			m.stats.WrittenBytes += uint64(j.key.size)
		} else {
			m.stats.Hits++
			m.stats.ReadBytes += uint64(j.key.size)
		}
	} else if j.fill {
		m.stats.Dropped++
	} else {
		m.stats.Misses++
	}
	if j.generation != m.generation {
		return
	}
	if timeout || j.trial && trialIOFailure {
		m.retry = time.Now().Add(30 * time.Second)
		m.generation++
	} else if j.trial && success {
		m.retry = time.Time{}
		m.generation++
		m.stats.Recoveries++
	}
	m.trial = false
}

// Fill never waits for eviction or publication. Own precisely the bytes
// charged against the worker limit before the source flight returns.
func (m *Manager) Fill(k Key, b []byte) {
	if int64(len(b)) != k.size {
		return
	}
	j := m.admit(k, true)
	if j == nil {
		m.mu.Lock()
		m.stats.Dropped++
		m.mu.Unlock()
		return
	}
	var watchdog *time.Timer
	if j.trial {
		watchdog = time.AfterFunc(time.Until(j.deadline), func() { j.finish(false, true, nil) })
	}
	owned := make([]byte, len(b))
	copy(owned, b)
	go func() {
		defer j.release()
		ok, err := j.store.Put(k, owned)
		if watchdog == nil || watchdog.Stop() {
			j.finish(ok, false, err)
		}
	}()
}
