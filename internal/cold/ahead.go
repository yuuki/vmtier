package cold

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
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

// packWork is what a query holds of a pack whose index it has.
type packWork struct {
	// data is the index until the query selected from it. Its size is charged as read
	// ahead until then.
	data []byte
	// err is the failure of the pack, which the query reports in the turn of the pack.
	err error

	// idx is the selection, with the blocks in the order of their offsets, and charged
	// what they cost.
	idx     *pack.Index
	blocks  []selectedBlock
	charged queryWork
	// next is the first block without a read, and ranges are the reads of the blocks
	// before it that the query did not use yet.
	next   int
	ranges []blockRange
}

// blockRange is a range that a query started to read before it waits for it, or a
// cached block, which has its bytes and no flight.
type blockRange struct {
	group  []selectedBlock
	raw    []byte
	flight *sharedRead
	gaps   int64
}

// workAhead starts reads whose results the query will need, in the order in which it
// needs them: the blocks of the current pack, those of the next packs whose indexes
// have arrived, and further indexes. It never waits, and changes neither the result
// nor the error of the query (specs/readahead.qnt).
func (s *packSearch) workAhead(ctx context.Context) {
	if s.aheadLimit <= 0 {
		return
	}
	more := s.current == nil || s.startRanges(ctx, s.selected[s.turn].Ref.DataKey, s.current)
	for i := s.turn + 1; more && s.current != nil && i < min(len(s.selected), s.turn+s.aheadLimit); i++ {
		if !s.selectAhead(ctx, i) {
			break
		}
		more = s.startRanges(ctx, s.selected[i].Ref.DataKey, s.packs[i])
	}
	s.readAhead(ctx, s.turn)
}

// workWhileWaiting returns when a read that the query waits for has ended, or its
// context. Until then it works ahead whenever any of its other reads ends.
func (s *packSearch) workWhileWaiting(ctx context.Context, flight *sharedRead) {
	for {
		ends := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())}, {Dir: reflect.SelectRecv, Chan: reflect.ValueOf(flight.done)}}
		for _, other := range s.runningAhead() {
			if other != flight {
				ends = append(ends, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(other.done)})
			}
		}
		if len(ends) == 2 {
			return
		}
		if ended, _, _ := reflect.Select(ends); ended < 2 {
			return
		}
		s.workAhead(ctx)
	}
}

// runningAhead returns the reads ahead of the query that did not end yet.
func (s *packSearch) runningAhead() []*sharedRead {
	s.flying = slices.DeleteFunc(s.flying, func(flight *sharedRead) bool {
		select {
		case <-flight.done:
			return true
		default:
			return false
		}
	})
	return s.flying
}

// mayStart reports whether the query may start one more read ahead. The running
// queries divide the reads ahead, so that one with many packs does not hold them all
// while the others read one object after another.
func (s *packSearch) mayStart() bool {
	share := s.aheadLimit / int(max(1, s.r.searches.Load()))
	return len(s.runningAhead()) < max(1, share)
}

// readAhead starts to read the indexes of the pack whose turn it is and of the next
// packs, in their order. It charges their bytes, and stops at the first that does
// not fit.
func (s *packSearch) readAhead(ctx context.Context, turn int) {
	for s.aheadEnd = max(s.aheadEnd, turn); s.aheadEnd < min(len(s.selected), turn+s.aheadLimit); s.aheadEnd++ {
		size := s.selected[s.aheadEnd].Ref.IndexBytes
		if s.packs[s.aheadEnd] != nil {
			continue
		}
		if size > s.limit-s.work.used() {
			return
		}
		if !s.mayStart() {
			return
		}
		read, ok := s.r.startAhead(ctx, s.selected[s.aheadEnd], s.diskBudget, s.aheadLimit)
		if !ok {
			return
		}
		if read != nil {
			s.ahead[s.aheadEnd] = read
			s.flying = append(s.flying, read.flight)
			s.work.ahead += size
		}
	}
}

// startAhead joins the read of an index or starts one, as tryFlight does. It returns
// no read if the index is cached.
func (r *Reader) startAhead(ctx context.Context, entry selectedPack, diskBudget time.Duration, limit int) (*aheadRead, bool) {
	ck, ref := r.indexCacheKey(entry), entry.Ref
	read := &aheadRead{granted: diskBudget, remaining: diskBudget}
	var budget *time.Duration
	if r.Disk != nil {
		budget = &read.remaining
	}
	var ok bool
	read.flight, read.leave, ok = r.tryFlight(ctx, ck, budget, limit, r.objectRead(ck, ref.IndexKey, 0, -1, ref.IndexSHA256, ref.IndexBytes, entry.diskKey))
	if read.flight == nil {
		return nil, ok
	}
	r.CacheMisses.Add(1)
	return read, true
}

// tryFlight joins a shared read or starts one. It never waits, and never takes a
// shared read that another query could need: it reports false if it can do neither
// now, and returns no flight if the bytes are cached.
func (r *Reader) tryFlight(ctx context.Context, ck string, budget *time.Duration, limit int, read flightFunc) (*sharedRead, func(), bool) {
	r.cache.mu.Lock()
	defer r.cache.mu.Unlock()
	if r.cache.entries[ck] != nil {
		return nil, nil, true
	}
	flight := r.cache.flights[ck]
	var leave func()
	switch {
	case ctx.Err() != nil:
		return nil, nil, false
	case flight != nil && flight.waiters == 0:
		return nil, nil, false
	case flight != nil:
		if budget != nil {
			leave = flight.disk.Join(ctx, budget)
		}
	case len(r.cache.flights) >= limit:
		return nil, nil, false
	default:
		var err error
		if flight, leave, err = r.startFlightLocked(ctx, ck, budget, read); err != nil {
			return nil, nil, false
		}
	}
	flight.waiters++
	return flight, leave, true
}

// selectAhead selects the blocks of a later pack if its index has arrived. It reports
// false if the pack must wait, which also holds for all packs after it.
func (s *packSearch) selectAhead(ctx context.Context, turn int) bool {
	p := s.packs[turn]
	if p == nil {
		if p = s.takeArrived(ctx, turn); p == nil {
			return false
		}
		s.packs[turn] = p
	}
	if p.idx != nil {
		return true
	}
	if p.err != nil || s.full {
		return false
	}
	before := s.work
	s.work.ahead -= s.selected[turn].Ref.IndexBytes
	s.tentative = true
	err := s.selectPack(ctx, turn, p)
	s.tentative = false
	if err == nil {
		return true
	}
	// The query reports a failure in the turn of this pack, because one before it can
	// fail first. A refusal is decided again then: without the work ahead of other
	// packs the query may have enough room. As the room shrinks from pack to pack, the
	// query selects no more ahead, and so decodes at most one index twice.
	before.peak, before.indexPeak = s.work.peak, s.work.indexPeak
	s.work, p.charged = before, queryWork{}
	if querylimit.Reason(err) != "" {
		s.full = true
	} else {
		p.err = err
	}
	return false
}

// takeArrived returns the index of a later pack, or its error, if the query need not
// wait for it. Its bytes stay charged as read ahead.
func (s *packSearch) takeArrived(ctx context.Context, turn int) *packWork {
	size := s.selected[turn].Ref.IndexBytes
	if read := s.ahead[turn]; read != nil {
		select {
		case <-read.flight.done:
		default:
			return nil
		}
		data, taken, err := s.takeAhead(ctx, turn)
		if !taken {
			return nil
		}
		s.work.ahead += size
		return &packWork{data: data, err: err}
	}
	if size > s.limit-s.work.used() {
		return nil
	}
	data, hit := s.r.cacheGet(s.r.indexCacheKey(s.selected[turn]))
	if !hit {
		return nil
	}
	s.r.CacheHits.Add(1)
	s.work.ahead += size
	return &packWork{data: data}
}

// startRanges starts to read the blocks of a selected pack, and reports whether it
// started all of them. It leaves the room that one more range needs for its gaps, so
// the ranges of later packs take none from the pack that the query reads. Indexes that
// are only read ahead can still take that room.
func (s *packSearch) startRanges(ctx context.Context, key string, p *packWork) bool {
	r := s.r
	for p.next < len(p.blocks) {
		b := p.blocks[p.next].ref
		if raw, hit := r.cacheGet(blockCacheKey(key, b)); hit {
			r.CacheHits.Add(1)
			p.ranges = append(p.ranges, blockRange{group: p.blocks[p.next : p.next+1], raw: raw})
			p.next++
			continue
		}
		if s.limit-s.work.used() < 2*maxCombinedRangeBytes || r.CacheStats().Inflight >= s.aheadLimit || !s.mayStart() {
			return false
		}
		last, length, gaps := r.combinedRange(key, p.blocks, p.next, s.gapRoom())
		group := p.blocks[p.next:last]
		flight, _, ok := r.tryFlight(ctx, rangeCacheKey(key, group, length), nil, s.aheadLimit, r.rangeRead(key, group, b.Offset, length))
		if !ok || flight == nil {
			return false
		}
		r.CacheMisses.Add(uint64(len(group)))
		s.chargeGaps(gaps)
		s.flying = append(s.flying, flight)
		p.ranges = append(p.ranges, blockRange{group: group, flight: flight, gaps: gaps})
		p.next = last
	}
	return true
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

// abandonAhead gives up the work for the packs after the current one, and returns what
// it charged.
func (s *packSearch) abandonAhead() {
	for turn, read := range s.ahead {
		s.r.releaseFlight(read.flight, read.leave)
		s.work.ahead -= s.selected[turn].Ref.IndexBytes
		s.aheadEnd = min(s.aheadEnd, turn)
		delete(s.ahead, turn)
	}
	for turn, p := range s.packs {
		if p.idx == nil {
			s.work.ahead -= s.selected[turn].Ref.IndexBytes
		} else {
			s.work.read -= p.charged.read
			s.work.decoded -= p.charged.decoded
			s.work.result -= p.charged.result
			s.pending -= len(p.blocks)
		}
		s.releasePack(p)
		s.aheadEnd = min(s.aheadEnd, turn)
		delete(s.packs, turn)
	}
	// The query may need the indexes that it gave up again.
	s.indexRequests = len(s.selected)
}

// releasePack gives up the reads of a pack that the query did not use, and returns
// what the query charges only while it holds the pack.
func (s *packSearch) releasePack(p *packWork) {
	for _, started := range p.ranges {
		if started.flight != nil {
			s.r.releaseFlight(started.flight, nil)
		}
		s.work.gaps -= started.gaps
	}
	p.ranges = nil
	s.work.index -= p.charged.index
	p.charged.index = 0
}

// exceeds reports whether the query cannot charge more bytes. It gives up its work
// ahead first, so that never makes a query fail, and starts no more of it. While the
// query selects from a later pack it gives up nothing, and leaves the room for the
// gaps of one range.
func (s *packSearch) exceeds(more int64) bool {
	if s.tentative {
		return more > s.limit-maxCombinedRangeBytes-s.work.used()
	}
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
	n := s.r.blockRequests(key, blocks, s.roomInTurn())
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
		if s.ahead[i] != nil || s.packs[i] != nil {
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
func (r *Reader) blockRequests(key string, blocks []selectedBlock, room gapRoom) (n int) {
	for first := 0; first < len(blocks); {
		if r.cacheHas(blockCacheKey(key, blocks[first].ref)) {
			first++
			continue
		}
		last, length, gaps := r.combinedRange(key, blocks, first, room)
		if !r.cachedOrRead(rangeCacheKey(key, blocks[first:last], length)) {
			n++
		}
		first, room.total = last, room.total-gaps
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

// roomInTurn is the room for gaps without the work ahead and the ranges that the query
// holds: when it reads the next range, it can have used these ranges, and work ahead
// must not make the estimate of the requests stricter.
func (s *packSearch) roomInTurn() gapRoom {
	used := s.work.used() - s.work.ahead - s.work.gaps
	for _, p := range s.packs {
		used -= p.charged.read + p.charged.decoded + p.charged.result + p.charged.index
	}
	return gapRoom{total: s.limit - s.gapBytes + s.work.gaps, held: s.limit - used}
}
