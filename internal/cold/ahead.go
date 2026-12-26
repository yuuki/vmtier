package cold

import (
	"context"
	"errors"
	"time"

	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/querylimit"
)

// maxReadsAhead bounds the shared reads that may exist after a query started one
// ahead of its turn. The other shared reads remain for the reads whose result a
// query needs now: the stock server runs at most eight queries, and each waits for
// one read at a time. Canceled reads count until the store has unwound them.
const maxReadsAhead = maxSharedReads / 2

// aheadRead is an index read that a query started, or joined, before its turn.
type aheadRead struct {
	flight *sharedRead
	leave  func()
	// granted is the disk wait that the query had left at the start, and remaining
	// what this read leaves of it.
	granted, remaining time.Duration
}

// readsAhead returns the limit of shared reads for reads ahead. Half of the
// requests in flight and of the queue remain for other queries and the archiver.
func (r *Reader) readsAhead() int {
	limit := maxReadsAhead
	if budget, ok := r.Store.(objectstore.RequestBudget); ok {
		if n := budget.MaxConcurrentRequests(); n > 0 {
			limit = min(limit, n/2, budget.MaxQueuedRequests()/2)
		}
	}
	if r.Disk != nil {
		// A probe above the job limit would bypass the disk cache.
		stats := r.Disk.Stats()
		limit = min(limit, stats.JobLimit-stats.FillLimit)
	}
	return limit
}

// readAhead starts to read the indexes of the pack whose turn it is and of the next
// packs, in their order. It charges their bytes, and stops at the first that does
// not fit.
func (s *packSearch) readAhead(ctx context.Context, turn int) {
	for s.aheadEnd = max(s.aheadEnd, turn); s.aheadEnd < min(len(s.selected), turn+s.aheadLimit); s.aheadEnd++ {
		size := s.selected[s.aheadEnd].Ref.IndexBytes
		if size > s.limit-s.work.used() {
			return
		}
		read, ok := s.r.startAhead(ctx, s.selected[s.aheadEnd], s.diskBudget, s.aheadLimit)
		if !ok {
			return
		}
		if read != nil {
			s.ahead[s.aheadEnd] = read
			s.work.ahead += size
		}
	}
}

// startAhead joins the read of an index or starts one. It never waits, and never
// takes a shared read that another query could need: it reports false if it can do
// neither now, and returns no read if the index is cached.
func (r *Reader) startAhead(ctx context.Context, entry selectedPack, diskBudget time.Duration, limit int) (*aheadRead, bool) {
	ck := r.indexCacheKey(entry)
	read := &aheadRead{granted: diskBudget, remaining: diskBudget}
	var budget *time.Duration
	if r.Disk != nil {
		budget = &read.remaining
	}
	r.cache.mu.Lock()
	defer r.cache.mu.Unlock()
	if r.cache.entries[ck] != nil {
		return nil, true
	}
	flight := r.cache.flights[ck]
	switch {
	case ctx.Err() != nil:
		return nil, false
	case flight != nil && flight.waiters == 0:
		return nil, false
	case flight != nil:
		if budget != nil {
			read.leave = flight.disk.Join(ctx, budget)
		}
	case len(r.cache.flights) >= limit:
		return nil, false
	default:
		var err error
		ref := entry.Ref
		if flight, read.leave, err = r.startFlightLocked(ctx, ck, budget, r.objectRead(ck, ref.IndexKey, 0, -1, ref.IndexSHA256, ref.IndexBytes, entry.diskKey)); err != nil {
			return nil, false
		}
	}
	flight.waiters++
	read.flight = flight
	r.CacheMisses.Add(1)
	return read, true
}

// takeAhead waits for the read ahead of a pack, or reports false if there is none.
func (s *packSearch) takeAhead(ctx context.Context, turn int) ([]byte, bool, error) {
	read := s.ahead[turn]
	if read == nil {
		return nil, false, nil
	}
	delete(s.ahead, turn)
	data, err := s.r.awaitFlight(ctx, read.flight, read.leave)
	s.work.ahead -= s.selected[turn].Ref.IndexBytes
	if read.flight.disk != nil {
		s.chargeDisk(read.granted-read.remaining, read.flight.disk.End())
	}
	// Other requests filled the queue of the budget. The query would have sent this
	// one only now.
	if errors.Is(err, objectstore.ErrRequestQueueFull) {
		return nil, false, nil
	}
	return data, true, err
}

// chargeDisk charges the disk wait of a read ahead, which ended at end.
//
// Reads ahead wait for the disk at the same time, each for at most what the query
// had left when it started. They start in the order in which the query takes them, so
// the part of a wait up to the latest end is charged already.
func (s *packSearch) chargeDisk(wait time.Duration, end time.Time) {
	s.diskBudget = max(0, s.diskBudget-min(wait, max(0, end.Sub(s.diskCharged))))
	if end.After(s.diskCharged) {
		s.diskCharged = end
	}
}

// abandonAhead gives up the reads that the query did not take.
func (s *packSearch) abandonAhead() {
	for turn, read := range s.ahead {
		s.r.releaseFlight(read.flight, read.leave)
		s.work.ahead -= s.selected[turn].Ref.IndexBytes
		s.aheadEnd = min(s.aheadEnd, turn)
		delete(s.ahead, turn)
	}
}

// exceeds reports whether the query cannot charge more bytes. It gives up its reads
// ahead first, so they never make a query fail, and starts no more of them.
func (s *packSearch) exceeds(more int64) bool {
	if more <= s.limit-s.work.used() {
		return false
	}
	s.abandonAhead()
	s.aheadLimit = 0
	return more > s.limit-s.work.used()
}

func (r *Reader) indexCacheKey(entry selectedPack) string {
	if r.Disk != nil {
		return entry.diskKey.String()
	}
	return cacheKey(entry.Ref.IndexKey, 0, -1, entry.Ref.IndexSHA256)
}

// checkRequests refuses a query that cannot finish: the request budget admits the
// requests that it still needs, for the indexes from a pack on and for the blocks of
// one object, only after the deadline. Without this it would use the rate of all
// other queries until its timeout. It counts nothing that is cached or being read,
// and no block of a later pack, so it refuses no query that could finish alone.
func (s *packSearch) checkRequests(ctx context.Context, turn int, key string, blocks []selectedBlock) error {
	budget, ok := s.r.Store.(objectstore.RequestBudget)
	if !ok {
		return nil
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil
	}
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	late := func(n int) bool { return n > 0 && budget.EarliestRequest(n).After(deadline) }
	if !late(s.indexRequests + len(blocks)) {
		return nil
	}
	n := s.r.blockRequests(key, blocks, s.gapAllowance())
	if !late(s.indexRequests + n) {
		return nil
	}
	s.indexRequests = s.missingIndexes(turn)
	if n += s.indexRequests; !late(n) {
		return nil
	}
	return querylimit.Errorf(querylimit.RequestBudget, "query needs %d more object requests, which the S3 request budget cannot admit before its deadline", n)
}

// missingIndexes counts the indexes from a pack on that need a request.
func (s *packSearch) missingIndexes(turn int) (n int) {
	r := s.r
	for i := turn; i < len(s.selected); i++ {
		if s.ahead[i] != nil {
			continue
		}
		entry := s.selected[i]
		found := r.cachedOrRead(r.indexCacheKey(entry))
		if !found && (r.Disk == nil || !r.Disk.MayHold(entry.diskKey)) {
			n++
		}
	}
	return n
}

// cachedOrRead reports whether the bytes of a key are cached or being read.
func (r *Reader) cachedOrRead(ck string) bool {
	r.cache.mu.Lock()
	defer r.cache.mu.Unlock()
	return r.cache.entries[ck] != nil || r.cache.flights[ck] != nil
}

// blockRequests counts the reads that readBlocks needs.
func (r *Reader) blockRequests(key string, blocks []selectedBlock, allowance int64) (n int) {
	for first := 0; first < len(blocks); {
		if r.cacheHas(blockCacheKey(key, blocks[first].ref)) {
			first++
			continue
		}
		last, length, gaps := r.combinedRange(key, blocks, first, allowance)
		if !r.cachedOrRead(rangeCacheKey(key, blocks[first:last], length)) {
			n++
		}
		first, allowance = last, allowance-gaps
	}
	return n
}

// objectRead is the shared read of an immutable object or a range of it.
func (r *Reader) objectRead(ck, key string, offset, length int64, sum string, maxBytes int64, diskKey indexdisk.Key) flightFunc {
	return func(readCtx context.Context, group *indexdisk.Waiters) ([]byte, error) {
		// A previous flight may have filled the cache after our first lookup.
		if cached, ok := r.cacheGet(ck); ok {
			return cached, nil
		}
		if group != nil {
			data := r.Disk.Probe(readCtx, diskKey, group)
			if err := readCtx.Err(); err != nil {
				return nil, err
			}
			if data != nil {
				r.cachePut(ck, data)
				return data, nil
			}
		}
		data, err := r.readVerifiedObject(readCtx, key, offset, length, sum, maxBytes)
		if err != nil {
			return nil, err
		}
		if err := readCtx.Err(); err != nil {
			return nil, err
		}
		if group != nil {
			if int64(len(data)) != maxBytes {
				return nil, errors.New("index disagrees with committed pack descriptor")
			}
			r.Disk.Fill(diskKey, data)
		}
		r.cachePut(ck, data)
		return data, nil
	}
}
