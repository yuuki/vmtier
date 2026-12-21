package indexdisk

import (
	"container/list"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

type entry struct {
	name             string
	cost             int64
	pins             int
	bad, unavailable bool
	link             *list.Element
}

// Store owns the directory lock. The lifecycle lock spans every filesystem
// operation. The shorter metadata lock never spans an I/O operation.
type Store struct {
	life        sync.RWMutex
	dir         *os.File
	unit, limit int64
	count       int
	writer      sync.Mutex
	mu          sync.Mutex
	entries     map[string]*entry
	lru         list.List
	used        int64
	reserved    int64
	evictions   EvictionStats
	frozen      bool
	batchDone   func()
}

// Open requires a pre-existing private directory. Recovery is blocking and
// belongs on the initialization worker, before enabling any reads.
func Open(ctx context.Context, path string, limit int64, count int) (*Store, error) {

	if limit <= 0 || count <= 0 || count > 1_000_000 {
		return nil, errors.New("invalid disk index limits")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := lockDirectory(path)
	if err != nil {
		return nil, err
	}
	s, err := recoverLocked(ctx, dir, limit, count, nil)
	if err != nil {
		_ = dir.Close()
	}
	return s, err
}

// Each attempt starts with an empty table and the same locked descriptor.
func recoverLocked(ctx context.Context, dir *os.File, limit int64, count int, batchDone func()) (*Store, error) {
	if _, err := dir.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	s := &Store{batchDone: batchDone, dir: dir, limit: limit, count: count, entries: make(map[string]*entry)}
	if err := s.recover(ctx); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	s.life.Lock()
	defer s.life.Unlock()
	if s.dir == nil {
		return nil
	}
	err := s.dir.Close()
	s.dir = nil
	return err
}

func (s *Store) recover(ctx context.Context) error {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(s.fd(), &fs); err != nil {
		return err
	}
	s.unit = allocationUnit(fs)
	if s.unit <= 0 || s.unit > 1<<30 {
		return errUnsafe
	}
	if err := s.ensureMarker(ctx); err != nil {
		return err
	}
	// Validate the entire namespace before destructive recovery. A foreign
	// entry late in a scan must not cause earlier files to be deleted.
	if err := s.scan(ctx, false); err != nil {
		return err
	}
	if _, err := s.dir.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return s.scan(ctx, true)
}

// Persist the format marker before any disposable payloads. Repeat the
// barrier on reopen in case an earlier initializer died before syncing.
func (s *Store) ensureMarker(ctx context.Context) error {
	fd, err := unix.Openat(s.fd(), marker, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		if _, e := s.dir.Readdirnames(1); !errors.Is(e, io.EOF) {
			return errUnsafe
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		f, e := s.create(marker)
		if e != nil {
			return e
		}
		if e = f.Chmod(0600); e == nil {
			e = f.Sync()
		}
		if e = errors.Join(e, f.Close()); e != nil {
			return errors.Join(e, unix.Unlinkat(s.fd(), marker, 0))
		}
	} else {
		if err != nil {
			return err
		}
		f := os.NewFile(uintptr(fd), marker)
		defer f.Close()
		var st unix.Stat_t
		if err = unix.Fstat(fd, &st); err != nil {
			return err
		}
		if !privateFile(&st) || st.Size != 0 {
			return errUnsafe
		}
		if err = f.Sync(); err != nil {
			return err
		}
	}
	return s.dir.Sync()
}

func (s *Store) scan(ctx context.Context, apply bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, e := s.dir.Readdirnames(128)
		for _, name := range names {
			if name != marker {
				if err := s.restore(ctx, name, apply); err != nil {
					return err
				}
			}
		}
		if len(names) > 0 && s.batchDone != nil {
			s.batchDone()
		}
		if errors.Is(e, io.EOF) {
			return nil
		}
		if e != nil {
			return e
		}
	}
}

func (s *Store) restore(ctx context.Context, name string, apply bool) error {
	base, tmp := strings.CutSuffix(name, ".tmp")
	if !indexName(base) {
		return errUnsafe
	}
	var st unix.Stat_t
	if err := unix.Fstatat(s.fd(), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if !privateFile(&st) {
		return errUnsafe
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !apply {
		return nil
	}
	if tmp || st.Size <= 0 || st.Size > maxIndex || len(s.entries) >= s.count || s.cost(st.Size) > s.limit-s.used {
		return unix.Unlinkat(s.fd(), name, 0)
	}
	// Recovery indexes names only. Payloads remain untrusted until Get.
	s.insert(name, s.cost(st.Size))
	return nil
}

func (s *Store) cost(n int64) int64 { return ((n + s.unit - 1) / s.unit) * s.unit }
func (s *Store) insert(name string, cost int64) {
	e := &entry{name: name, cost: cost}
	e.link = s.lru.PushFront(e)
	s.entries[name] = e
	s.used += cost
}

// Get returns os.ErrNotExist for a miss. Any error requires a source read.
func (s *Store) Get(k Key) ([]byte, error) {
	s.life.RLock()
	defer s.life.RUnlock()
	if s.dir == nil {
		return nil, os.ErrClosed
	}
	read := s.pin(k)
	if read == nil {
		return nil, os.ErrNotExist
	}
	return read()
}

// The caller must keep the store open (life lock or manager job) and
// invoke a non-nil read exactly once, even if the flight has left.
func (s *Store) pin(k Key) func() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[k.name]
	if e == nil || e.unavailable || e.bad {
		return nil
	}
	e.pins++
	return func() ([]byte, error) { return s.readPinned(k, e) }
}

func (s *Store) readPinned(k Key, e *entry) ([]byte, error) {
	data, err := s.read(k)
	s.mu.Lock()
	e.pins--
	if err == nil {
		s.lru.MoveToFront(e.link)
	}
	if errors.Is(err, errUnsafe) || errors.Is(err, unix.ELOOP) {
		e.unavailable = true
		s.frozen = true
	}
	if errors.Is(err, ErrCorrupt) || errors.Is(err, unix.ENOENT) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		e.bad = true
	}
	drop := e.bad && e.pins == 0 && !e.unavailable
	if drop {
		e.unavailable = true
	}
	s.mu.Unlock()
	if drop {
		err = errors.Join(err, s.remove(e))
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (s *Store) remove(e *entry) error {
	var st unix.Stat_t
	err := unix.Fstatat(s.fd(), e.name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil {
		if !privateFile(&st) {
			err = errUnsafe
		} else {
			err = unix.Unlinkat(s.fd(), e.name, 0)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil && !errors.Is(err, unix.ENOENT) {
		e.unavailable = errors.Is(err, errUnsafe)
		s.frozen = true
		return err
	}
	s.lru.Remove(e.link)
	delete(s.entries, e.name)
	s.used -= e.cost
	return nil
}

// Preserve the pressure at selection time. Other removals can free space
// between planning and unlinking a victim.
type victim struct {
	*entry
	bytes, slots bool
}

type EvictionStats struct {
	BytesOnly, EntriesOnly, Both uint64
	ChargedBytes                 uint64
}

// plan reserves exclusive victims only when the whole fill fits. The single
// writer owns the freed capacity through rename. Readers can only free more.
func (s *Store) plan(name string, cost int64) ([]victim, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.frozen || cost > s.limit || s.entries[name] != nil {
		return nil, false
	}
	free, slots := s.limit-s.used, s.count-len(s.entries)
	var victims []victim
	node := s.lru.Back()
	for scanned := 0; free < cost || slots < 1; scanned++ {
		if node == nil || scanned == 64 {
			return nil, false
		}
		e := node.Value.(*entry)
		node = node.Prev()
		if e.pins != 0 || e.unavailable {
			continue
		}
		victims = append(victims, victim{e, free < cost, slots < 1})
		free += e.cost
		slots++
	}
	for _, e := range victims {
		e.unavailable = true
	}
	return victims, true
}

// Put skips a contended fill rather than queuing behind filesystem I/O.
// The caller owns b and must keep it immutable until Put returns.
func (s *Store) Put(k Key, b []byte) (bool, error) {
	s.life.RLock()
	defer s.life.RUnlock()
	if s.dir == nil {
		return false, os.ErrClosed
	}
	if !k.valid(b) {
		return false, ErrCorrupt
	}
	if !s.writer.TryLock() {
		return false, nil
	}
	defer s.writer.Unlock()
	cost := s.cost(k.size)
	victims, ok := s.plan(k.name, cost)
	if !ok {
		return false, nil
	}
	pending, err := s.reserve(k.name, cost, victims)
	if pending == nil {
		return false, err
	}
	leaked, err := s.publish(k, b)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case leaked:
		s.frozen = true
	case err != nil:
		s.reserved = 0
		s.lru.Remove(pending.link)
		delete(s.entries, k.name)
		s.used -= cost
	default:
		pending.unavailable = false
		s.reserved = 0
	}
	return err == nil, err
}

// reserve runs under writer. A concurrent invalidation may freeze the
// cache while an unlink is in flight. Leave all untouched victims in place.
func (s *Store) reserve(name string, cost int64, victims []victim) (*entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	for len(victims) > 0 && !s.frozen {
		e := victims[0]
		victims = victims[1:]
		s.mu.Unlock()
		err = s.remove(e.entry)
		s.mu.Lock()
		if err == nil {
			s.evictions.ChargedBytes += uint64(e.cost)
			switch {
			case e.bytes && e.slots:
				s.evictions.Both++
			case e.bytes:
				s.evictions.BytesOnly++
			default:
				s.evictions.EntriesOnly++
			}
		}
	}
	if s.frozen {
		for _, e := range victims {
			e.unavailable = false
		}
		return nil, err
	}
	s.insert(name, cost)
	pending := s.entries[name]
	pending.unavailable = true
	s.reserved = cost
	return pending, nil
}
