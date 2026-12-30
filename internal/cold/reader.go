// Package cold reads only committed native packs. It never restores a VM data directory.
package cold

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

type Reader struct {
	// Blob storage is not a catalog authority. Published keys are immutable by
	// allocation policy; a fresh nonce namespaces each archive attempt.
	Store              objectstore.BlobStore
	Repository         catalog.Repository
	BlobLocator        catalog.BlobLocator
	Tenants            map[string]bool
	Sources            []string
	SourceFingerprints map[string]string
	// ShardedSources declares which of the sources are shards (ADR 0039).
	ShardedSources []catalog.ShardedSource
	CoverageStart  int64
	DedupMS        int64
	LatenessMS     int64
	Age, Window    time.Duration
	// Allowance is how long after a window becomes eligible queries may still
	// do without it (ADR 0039). Retention must exceed Age + Allowance + Window.
	Allowance     time.Duration
	MaxQueryBytes int64
	Disk          *indexdisk.Manager
	CacheBytes    int64
	cache         immutableCache
	work          workCounters
	// indexReads counts the directories that searches read, by encoding:
	// JSON first, then binary. indexNanos is the time that the searches
	// spent to decode and select from them, without object I/O.
	indexReads, indexNanos [2]atomic.Uint64
	// searches is the number of queries that run.
	searches    atomic.Int64
	CacheHits   atomic.Uint64
	CacheMisses atomic.Uint64
	// CorruptReads counts object reads whose bytes are not the recorded
	// object: a SHA-256 or a length that differs from the catalog or the pack
	// directory, an object larger than its recorded size, or a directory whose
	// header disagrees with the catalog.
	CorruptReads atomic.Uint64
}

// corrupt counts a read of corrupt Cold data and returns its error.
func (r *Reader) corrupt(message string) error {
	r.CorruptReads.Add(1)
	return errors.New(message)
}

// RequiredEnd is the end of the range that queries need in Cold: every window
// that ends at or before it has been eligible for at least the publication
// allowance. Hot answers for a later window that is not published yet.
func (r *Reader) RequiredEnd(now time.Time) int64 {
	return r.windowEnd(now.Add(-r.Allowance))
}

// EligibleEnd is the end of the newest window that the archiver can publish.
// Archive lag is measured from it, so that the allowance hides no delay.
func (r *Reader) EligibleEnd(now time.Time) int64 {
	return r.windowEnd(now)
}

func (r *Reader) windowEnd(now time.Time) int64 {
	w := r.Window.Milliseconds()
	if w <= 0 {
		return r.CoverageStart
	}
	return (now.Add(-r.Age).UnixMilli() / w) * w
}
func (r *Reader) expectedContract() (catalog.Contract, error) {
	if !r.validConfig() {
		return catalog.Contract{}, errors.New("invalid Cold reader configuration")
	}
	want := catalog.Contract{CoverageStart: r.CoverageStart, WindowMS: r.Window.Milliseconds(), DedupMS: r.DedupMS, AgeMS: r.Age.Milliseconds(), LatenessMS: r.LatenessMS}
	for tenant, enabled := range r.Tenants {
		if !enabled {
			return catalog.Contract{}, errors.New("configured tenant must be enabled")
		}
		want.Tenants = append(want.Tenants, tenant)
	}
	seen := make(map[string]bool, len(r.Sources))
	for _, source := range r.Sources {
		if seen[source] {
			return catalog.Contract{}, errors.New("duplicate configured source")
		}
		seen[source] = true
		want.Sources = append(want.Sources, catalog.Source{ID: source, Fingerprint: r.SourceFingerprints[source]})
	}
	want.ShardedSources = r.ShardedSources
	return want, nil
}

func (r *Reader) validConfig() bool {
	if r.Store == nil || r.Repository == nil {
		return false
	}
	if r.Window.Milliseconds() <= 0 || r.Window%time.Millisecond != 0 || r.Age <= 0 || r.Age%time.Millisecond != 0 || r.LatenessMS < 0 || r.Age.Milliseconds() <= r.LatenessMS || r.Allowance < 0 || r.Allowance%time.Millisecond != 0 {
		return false
	}
	if len(r.Sources) == 0 || len(r.Tenants) == 0 || len(r.SourceFingerprints) != len(r.Sources) {
		return false
	}
	return r.CoverageStart >= 0 && r.DedupMS > 0 && r.MaxQueryBytes >= 0 && r.CacheBytes >= 0
}

// CatalogStatus validates the fixed authority and blob location. Contract and
// locator cannot change during this catalog's lifetime, so a subsequent Select
// can safely take a newer publication snapshot without reinterpreting its keys.
func (r *Reader) CatalogStatus(ctx context.Context) (catalog.Status, error) {
	want, err := r.expectedContract()
	if err != nil {
		return catalog.Status{}, err
	}
	state, err := r.Repository.Status(ctx)
	if err != nil {
		return state, err
	}
	// Streams added later make the stored contract cover this configuration.
	if !catalog.ContractCovers(state.Contract, want) {
		return state, errors.New("catalog immutable contract differs from reader configuration")
	}
	blob, err := catalog.NormalizeBlobLocator(r.BlobLocator)
	if err != nil {
		return state, err
	}
	if state.Blob != blob {
		return state, errors.New("catalog blob locator differs from reader configuration")
	}
	return state, nil
}

func repositoryCoverage(state catalog.Status) map[string]int64 {
	out := make(map[string]int64, len(state.Contract.Tenants))
	for _, stream := range state.Coverage {
		previous, ok := out[stream.Tenant]
		if !ok || stream.End < previous {
			out[stream.Tenant] = stream.End
		}
	}
	return out
}

// configuredCoverage is the coverage end of each configured tenant over its
// configured sources. Streams added to the catalog after this process's
// configuration do not make it unready: a process configured with them
// reports their lag (ADR 0008).
func (r *Reader) configuredCoverage(state catalog.Status) map[string]int64 {
	sources := make(map[string]bool, len(r.Sources))
	for _, source := range r.Sources {
		sources[source] = true
	}
	configured := state
	configured.Coverage = nil
	for _, stream := range state.Coverage {
		if r.Tenants[stream.Tenant] && sources[stream.SourceID] {
			configured.Coverage = append(configured.Coverage, stream)
		}
	}
	return repositoryCoverage(configured)
}

func (r *Reader) Ready(ctx context.Context) (map[string]int64, error) {
	state, err := r.CatalogStatus(ctx)
	if err != nil {
		return nil, err
	}
	out := r.configuredCoverage(state)
	need := r.RequiredEnd(time.Now())
	for tenant, end := range out {
		if end < need {
			return out, fmt.Errorf("archive coverage for %s ends at %d; required %d", tenant, end, need)
		}
	}
	return out, nil
}

// cached reads the range [offset,offset+length) of an immutable object, or
// with a negative length the whole object. maxBytes, when positive, is the
// size that the catalog records for a whole object; a store that can bound a
// read refuses a larger object before it buffers the body.
func (r *Reader) cached(ctx context.Context, key string, offset, length int64, sum string, maxBytes int64) ([]byte, error) {
	return r.cachedBytes(ctx, key, offset, length, sum, maxBytes, indexdisk.Key{}, nil)
}

func (r *Reader) cachedBytes(ctx context.Context, key string, offset, length int64, sum string, maxBytes int64, diskKey indexdisk.Key, budget *time.Duration) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ck := cacheKey(key, offset, length, sum)
	if budget != nil {
		ck = diskKey.String()
	}
	b, ok := r.cacheGet(ck)
	if ok {
		r.CacheHits.Add(1)
		return b, nil
	}
	r.CacheMisses.Add(1)
	return r.flightRead(ctx, ck, budget, r.objectRead(ck, key, offset, length, sum, maxBytes, diskKey))
}

func (r *Reader) readVerifiedObject(readCtx context.Context, key string, offset, length int64, sum string, maxBytes int64) ([]byte, error) {
	var data []byte
	var err error
	if length < 0 && maxBytes > 0 {
		data, err = objectstore.GetAtMost(readCtx, r.Store, key, maxBytes)
	} else if length < 0 {
		data, err = r.Store.Get(readCtx, key)
	} else {
		data, err = r.Store.GetRange(readCtx, key, offset, length)
	}
	if err != nil {
		// The range and the bound come from recorded sizes, so an object
		// of another size is corrupt; a read under the general object
		// limit only is not.
		if (length >= 0 || maxBytes > 0) && errors.Is(err, objectstore.ErrSizeMismatch) {
			r.CorruptReads.Add(1)
		}
		return nil, err
	}
	if length >= 0 && int64(len(data)) != length {
		return nil, r.corrupt("Range GET length differs from directory")
	}
	if pack.Sum(data) != sum {
		return nil, r.corrupt("immutable object checksum mismatch")
	}
	return data, nil
}
func (r *Reader) Search(ctx context.Context, sq *storage.SearchQuery) ([]storage.MetricBlock, error) {
	a, p, e := gateway.Tenant(sq)
	if e != nil {
		return nil, e
	}
	if sq.MinTimestamp > sq.MaxTimestamp {
		return nil, errors.New("invalid query interval")
	}
	tenant := fmt.Sprintf("%d:%d", a, p)
	if !r.Tenants[tenant] {
		return nil, errors.New("tenant not configured")
	}
	limit := r.MaxQueryBytes
	if limit <= 0 {
		limit = 128 << 20
	}
	matcher, e := gateway.CompileMatcher(sq.TagFilterss)
	if e != nil {
		return nil, e
	}
	selected, coverage, e := r.selectPacks(ctx, tenant, sq, matcher, limit)
	if e != nil {
		return nil, e
	}
	required := r.RequiredEnd(time.Now())
	if coverage < required && sq.MaxTimestamp >= coverage && sq.MinTimestamp < required {
		return nil, fmt.Errorf("unarchived required interval [%d,%d)", coverage, required)
	}
	search := packSearch{r: r, sq: sq, tenant: tenant, matcher: matcher, predicates: labelPredicates(matcher), limit: limit, selected: selected, aheadLimit: r.readsAhead(), ahead: map[int]*aheadRead{}, packs: map[int]*packWork{}, indexRequests: len(selected)}
	ctx = objectstore.WithQuery(ctx)
	r.searches.Add(1)
	defer r.searches.Add(-1)
	defer r.recordWork(&search.work)
	defer search.abandonAhead()
	if r.Disk != nil {
		search.diskBudget = r.Disk.Budget()
	}
	if e := search.checkIndexBytes(); e != nil {
		return nil, e
	}
	if e := search.checkRequests(ctx, 0, "", nil); e != nil {
		return nil, e
	}
	for turn := range selected {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		if e := search.readPack(ctx, turn); e != nil {
			return nil, e
		}
	}
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	return search.result, nil
}

// packSearch collects the blocks of one Search, charging its logical work
// against limit.
type packSearch struct {
	diskBudget time.Duration
	r          *Reader
	sq         *storage.SearchQuery
	tenant     string
	matcher    *gateway.Matcher
	// predicates are the filters of matcher that a binary index can use to
	// narrow a pack to candidate series.
	predicates [][]pack.LabelPredicate
	limit      int64
	work       queryWork
	result     []storage.MetricBlock
	selected   []selectedPack
	// ahead has the index reads that are started, by the position of their pack in
	// selected, and aheadEnd is the first pack for which none was tried.
	ahead                map[int]*aheadRead
	aheadLimit, aheadEnd int
	// turn is the pack that the query reads now. current is its selection, or nil while
	// the query still needs its index, and packs are the later packs whose index it has.
	turn    int
	current *packWork
	packs   map[int]*packWork
	// pending counts the selected blocks of current and packs. tentative is set while the
	// query selects from a later pack, and full once one did not fit.
	pending   int
	tentative bool
	full      bool
	// flying are the reads ahead of the query, of which some may have ended.
	flying []*sharedRead
	// diskCharged is the end of the disk waits that reads ahead were charged for.
	diskCharged time.Time
	// gapBytes counts the bytes that lie between selected blocks and were read with
	// them.
	gapBytes int64
	// indexRequests is the last count of the indexes that need a request.
	indexRequests int
}

// checkIndexBytes refuses, before the first read, a query whose encoded indexes alone
// exceed the limit, because it would have to read them all.
func (s *packSearch) checkIndexBytes() error {
	left := s.limit
	for _, entry := range s.selected {
		if entry.Ref.IndexBytes > left {
			return querylimit.Errorf(querylimit.ReadBytes, "query index/read byte limit exceeded")
		}
		left -= entry.Ref.IndexBytes
	}
	return nil
}

// readPack appends the matching blocks of the pack whose turn it is to the result.
func (s *packSearch) readPack(ctx context.Context, turn int) error {
	s.turn = turn
	s.workAhead(ctx)
	p := s.packs[turn]
	delete(s.packs, turn)
	switch {
	case p == nil:
		data, err := s.readIndex(ctx, turn)
		if err != nil {
			return err
		}
		p = &packWork{data: data}
	case p.err != nil:
		return p.err
	case p.idx == nil:
		s.work.ahead -= s.selected[turn].Ref.IndexBytes
	}
	s.aheadEnd = max(s.aheadEnd, turn+1)
	defer s.releasePack(p)
	key := s.selected[turn].Ref.DataKey
	if p.idx == nil {
		if err := s.selectPack(ctx, turn, p); err != nil {
			return err
		}
	} else if err := s.checkRequests(ctx, turn+1, key, p.blocks[p.next:]); err != nil {
		return err
	}
	s.current = p
	defer func() { s.current = nil }()
	decoded, err := s.readBlocks(ctx, key, p)
	if err != nil {
		return err
	}
	s.pending -= len(p.blocks)
	s.result = append(s.result, decoded...)
	return nil
}

// readIndex returns the encoded index of a selected pack.
func (s *packSearch) readIndex(ctx context.Context, turn int) ([]byte, error) {
	entry := s.selected[turn]
	ref := entry.Ref
	data, taken, err := s.takeAhead(ctx, turn)
	if s.exceeds(ref.IndexBytes) {
		return nil, querylimit.Errorf(querylimit.ReadBytes, "query index/read byte limit exceeded")
	}
	if taken {
		return data, err
	}
	if s.r.Disk == nil {
		return s.r.cached(ctx, ref.IndexKey, 0, -1, ref.IndexSHA256, ref.IndexBytes)
	}
	return s.r.cachedBytes(ctx, ref.IndexKey, 0, -1, ref.IndexSHA256, ref.IndexBytes, entry.diskKey, &s.diskBudget)
}

// selectPack selects the blocks of a pack from its index, charging the bytes of the
// index, its decoded size and the work of the blocks, and checks that the request
// budget admits their reads.
func (s *packSearch) selectPack(ctx context.Context, turn int, p *packWork) error {
	entry, before := s.selected[turn], s.work
	idx, err := s.decodeIndex(ctx, p.data, entry)
	// The current pack must not keep what it charged after an error either.
	p.charged.index = s.work.index - before.index
	if err != nil {
		return err
	}
	blocks, err := s.selectBlocks(idx)
	if err != nil {
		return err
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i].ref.Offset < blocks[j].ref.Offset })
	if err := s.checkRequests(ctx, turn+1, entry.Ref.DataKey, blocks); err != nil {
		return err
	}
	p.data, p.idx, p.blocks = nil, idx, blocks
	p.charged.read = s.work.read - before.read
	p.charged.decoded = s.work.decoded - before.decoded
	p.charged.result = s.work.result - before.result
	s.pending += len(blocks)
	return nil
}

// maxParsedRatio bounds pack.IndexMemoryEstimate of a JSON index by its encoded size.
// A label has the least text for its estimate: at least 8 bytes in the object and 5 in
// the native name, for 98.
const maxParsedRatio = 16

// decodeIndex decodes the directory of a selected pack, charging both its bytes
// and its decoded size, and checks it against the catalog. For a binary index
// it returns only the series that can match the query.
func (s *packSearch) decodeIndex(ctx context.Context, data []byte, entry selectedPack) (*pack.Index, error) {
	if s.exceeds(entry.Ref.IndexBytes) {
		return nil, querylimit.Errorf(querylimit.ReadBytes, "query index/read byte limit exceeded")
	}
	s.work.read += int64(len(data))
	s.work.observe()
	if s.exceeds(0) {
		return nil, querylimit.Errorf(querylimit.ReadBytes, "query index/read byte limit exceeded")
	}
	if int64(len(data)) != entry.Ref.IndexBytes {
		return nil, s.r.corrupt("index disagrees with committed pack descriptor")
	}
	var idx *pack.Index
	var err error
	encoding, started := indexEncoding(data), time.Now()
	// The decoder of a JSON index needs the memory before the query can charge it, so
	// it runs ahead only if the largest result fits.
	if s.tentative && encoding != 1 && s.exceeds(maxParsedRatio*int64(len(data))) {
		return nil, querylimit.Errorf(querylimit.DecodedBytes, "query parsed-index work budget exceeded")
	}
	if encoding == 1 {
		idx, err = s.selectSeries(ctx, data, entry)
	} else {
		idx, err = s.parseIndex(data, entry)
	}
	if !s.tentative || querylimit.Reason(err) == "" {
		s.r.indexReads[encoding].Add(1)
	}
	s.r.indexNanos[encoding].Add(uint64(time.Since(started)))
	if err != nil {
		return nil, err
	}
	return idx, nil
}

// checkHeader compares the header of a directory with the committed window
// and pack descriptor.
func (s *packSearch) checkHeader(idx *pack.Index, entry selectedPack) error {
	if idx.Tenant.String() != s.tenant || idx.Start != entry.Start || idx.End != entry.End {
		return s.r.corrupt("index disagrees with committed catalog")
	}
	if idx.Size != entry.Ref.DataBytes || idx.SHA256 != entry.Ref.DataSHA256 {
		return s.r.corrupt("index disagrees with committed pack descriptor")
	}
	return nil
}

// parseIndex decodes and validates a complete JSON directory.
func (s *packSearch) parseIndex(data []byte, entry selectedPack) (*pack.Index, error) {
	idx, err := pack.ParseIndex(data, pack.Limits{})
	if err != nil {
		return nil, err
	}
	// Charge the structural estimate of a directory while the query holds its pack,
	// rather than summing historical directories that it no longer retains.
	s.work.index += pack.IndexMemoryEstimate(idx)
	s.work.observe()
	if s.exceeds(0) {
		return nil, querylimit.Errorf(querylimit.DecodedBytes, "query parsed-index work budget exceeded")
	}
	if err := s.checkHeader(idx, entry); err != nil {
		return nil, err
	}
	return idx, nil
}

// selectSeries reads a binary directory in place. The label postings narrow
// the directory to candidate series; the query's matcher then decides each
// candidate, so the postings can only save work and never add a series. The
// returned directory holds the matching series that have a block in the
// query interval. Its decoded size is charged as each series is added.
func (s *packSearch) selectSeries(ctx context.Context, data []byte, entry selectedPack) (*pack.Index, error) {
	view, err := pack.OpenIndexView(data, pack.Limits{})
	if err != nil {
		return nil, err
	}
	idx := view.Header()
	if err := s.checkHeader(&idx, entry); err != nil {
		return nil, err
	}
	candidates, err := view.Candidates(s.predicates)
	if err != nil {
		return nil, err
	}
	// The selection holds bitmaps of the series and the candidate list.
	s.work.index += 256 + int64(view.SeriesCount()) + int64(len(candidates))*8
	s.work.observe()
	if s.exceeds(0) {
		return nil, querylimit.Errorf(querylimit.DecodedBytes, "query parsed-index work budget exceeded")
	}
	for n, i := range candidates {
		if n%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		series, err := view.Series(i)
		if err != nil {
			return nil, err
		}
		if !s.matcher.MatchLabels(series.Labels) || !s.overlaps(series.Blocks) {
			continue
		}
		idx.Series = append(idx.Series, series)
		s.work.index += pack.SeriesMemoryEstimate(series)
		s.work.observe()
		if s.exceeds(0) {
			return nil, querylimit.Errorf(querylimit.DecodedBytes, "query parsed-index work budget exceeded")
		}
	}
	s.work.observe()
	return &idx, nil
}

// overlaps reports whether any block has a physical extent inside the query
// interval.
func (s *packSearch) overlaps(blocks []pack.BlockRef) bool {
	for _, b := range blocks {
		if b.MaxTimestamp >= s.sq.MinTimestamp && b.MinTimestamp <= s.sq.MaxTimestamp {
			return true
		}
	}
	return false
}

// indexEncoding is the position of the encoding of data in Reader.indexReads.
func indexEncoding(data []byte) int {
	if pack.IsBinaryIndex(data) {
		return 1
	}
	return 0
}

// selectBlocks returns the blocks of matching series that overlap the query
// interval, reserving their work before any payload I/O.
func (s *packSearch) selectBlocks(idx *pack.Index) ([]selectedBlock, error) {
	var blocks []selectedBlock
	for i, series := range idx.Series {
		if !s.matcher.MatchLabels(series.Labels) {
			continue
		}
		for j, b := range series.Blocks {
			if b.MaxTimestamp < s.sq.MinTimestamp || b.MinTimestamp > s.sq.MaxTimestamp {
				continue
			}
			// Reserve all bytes before any payload I/O, including cache hits
			// and physical rows before clipping. The gaps between blocks are
			// charged while their range is held.
			// Decoding temporarily owns portable timestamp/value arrays as
			// well as the retained VM arrays. Charge both, plus copied native
			// names and per-block/selection/response bookkeeping allowances.
			read, decoded := b.Length, int64(b.Rows)*32
			resultEstimate := int64(len(series.NativeName))*2 + 512
			if s.exceeds(read+decoded+resultEstimate) || len(s.result)+s.pending+len(blocks) >= 100000 {
				return nil, querylimit.Errorf(querylimit.DecodedBytes, "query decoded/read budget exceeded")
			}
			s.work.read += read
			s.work.decoded += decoded
			s.work.result += resultEstimate
			s.work.observe()
			blocks = append(blocks, selectedBlock{i, j, b})
		}
	}
	return blocks, nil
}

// labelPredicates converts the filters of a query that reject a missing
// label into the predicates of a binary index.
func labelPredicates(m *gateway.Matcher) [][]pack.LabelPredicate {
	groups := m.Prefilters()
	out := make([][]pack.LabelPredicate, len(groups))
	for i, group := range groups {
		out[i] = make([]pack.LabelPredicate, len(group))
		for j, f := range group {
			out[i][j] = pack.LabelPredicate{Name: f.Key, Value: f.Value, Match: f.Match}
		}
	}
	return out
}

// Range groups stay within one immutable object. A single block is bounded to at
// most 512 KiB by ParseIndex's default limits. A range includes a gap between two
// selected blocks if it is at most maxRangeGapBytes, because the request budget and
// the latency of one more request cost more than these bytes.
const (
	maxCombinedRangeBytes int64 = 4 << 20
	maxRangeGapBytes      int64 = 256 << 10
)

type selectedBlock struct {
	series, block int
	ref           pack.BlockRef
}

// gapRoom bounds the bytes between selected blocks that a query may still read. A
// query without room reads the blocks apart: gaps never make it fail.
type gapRoom struct {
	// total bounds the gaps of all further ranges together, and held those of one
	// range, because they need room in the query limit only with their range.
	total, held int64
}

func (s *packSearch) gapRoom() gapRoom {
	return gapRoom{total: s.limit - s.gapBytes, held: s.limit - s.work.used()}
}

// readBlocks reads and decodes the selected blocks of one object, in the order of
// their offsets. Before it waits for a read it starts others.
func (s *packSearch) readBlocks(ctx context.Context, key string, p *packWork) ([]storage.MetricBlock, error) {
	var result []storage.MetricBlock
	for len(p.ranges) > 0 || p.next < len(p.blocks) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(p.ranges) == 0 || p.ranges[0].flight != nil {
			s.workAhead(ctx)
		}
		group, raw, gaps, err := s.nextGroup(ctx, key, p)
		if err == nil {
			result, err = loadGroup(ctx, result, p.idx, group, raw)
		}
		s.work.gaps -= gaps
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// nextGroup returns the next blocks of a pack that share one read, the bytes from the
// first to the last of them, and the bytes of the gaps that it charged.
func (s *packSearch) nextGroup(ctx context.Context, key string, p *packWork) ([]selectedBlock, []byte, int64, error) {
	if len(p.ranges) == 0 {
		group, raw, gaps, err := s.readGroup(ctx, key, p.blocks, p.next)
		p.next += len(group)
		return group, raw, gaps, err
	}
	next := p.ranges[0]
	p.ranges = p.ranges[1:]
	if next.flight == nil {
		return next.group, next.raw, 0, nil
	}
	s.workWhileWaiting(ctx, next.flight)
	raw, err := s.r.awaitFlight(ctx, next.flight, nil)
	if errors.Is(err, objectstore.ErrRequestQueueFull) {
		// Other requests filled the queue of the budget. The query would have sent this
		// one only now.
		first, last := next.group[0].ref, next.group[len(next.group)-1].ref
		raw, err = s.r.readRange(ctx, key, next.group, first.Offset, last.Offset+last.Length-first.Offset)
	}
	return next.group, raw, next.gaps, err
}

// readGroup returns the blocks starting at first that share one read, and the
// bytes from the first to the last of them: a cached block alone, or the near
// blocks that fit in one combined range, with the bytes of their gaps.
func (s *packSearch) readGroup(ctx context.Context, key string, blocks []selectedBlock, first int) ([]selectedBlock, []byte, int64, error) {
	r, b := s.r, blocks[first].ref
	if raw, hit := r.cacheGet(blockCacheKey(key, b)); hit {
		r.CacheHits.Add(1)
		return blocks[first : first+1], raw, 0, nil
	}
	last, length, gaps := r.combinedRange(key, blocks, first, s.gapRoom())
	s.chargeGaps(gaps)
	r.CacheMisses.Add(uint64(last - first))
	group := blocks[first:last]
	raw, err := r.readRange(ctx, key, group, b.Offset, length)
	return group, raw, gaps, err
}

// chargeGaps charges the gaps of a range until the query has decoded it.
func (s *packSearch) chargeGaps(gaps int64) {
	s.gapBytes += gaps
	s.work.gaps += gaps
	s.work.observe()
}

// combinedRange returns the end of the blocks from first on, which is not cached,
// that fit in one combined range, the length of the range, and the bytes in it that
// lie between the blocks. It passes over cached blocks like over a gap, and reads them
// again if an uncached block follows: a request costs more.
func (r *Reader) combinedRange(key string, blocks []selectedBlock, first int, room gapRoom) (last int, length, gaps int64) {
	start := blocks[first].ref.Offset
	last, length = first+1, blocks[first].ref.Length
	end, passed := start+length, int64(0) // the end and the gaps of the blocks before i
	for i := last; i < len(blocks); i++ {
		next := blocks[i].ref
		if next.Offset < end || next.Offset-(start+length) > maxRangeGapBytes || next.Offset+next.Length-start > maxCombinedRangeBytes {
			break
		}
		passed += next.Offset - end
		end = next.Offset + next.Length
		if passed > min(room.total, room.held) {
			break
		}
		if !r.cacheHas(blockCacheKey(key, next)) {
			last, length, gaps = i+1, end-start, passed
		}
	}
	return last, length, gaps
}

func blockCacheKey(key string, b pack.BlockRef) string {
	return cacheKey(key, b.Offset, b.Length, b.SHA256)
}

// rangeCacheKey identifies the shared read of a combined range by the positions and
// checksums of its blocks: a changed directory cannot share data, and neither can two
// ranges with equal bytes at different positions.
func rangeCacheKey(key string, group []selectedBlock, length int64) string {
	sums := sha256.New()
	for _, selected := range group {
		_, _ = fmt.Fprintf(sums, "%d:%d:%s,", selected.ref.Offset, selected.ref.Length, selected.ref.SHA256)
	}
	return cacheKey(key, group[0].ref.Offset, length, hex.EncodeToString(sums.Sum(nil)))
}

// readRange reads the combined range [start,start+length) of group's blocks
// once for all concurrent callers, verifying each block before caching it.
func (r *Reader) readRange(ctx context.Context, key string, group []selectedBlock, start, length int64) ([]byte, error) {
	return r.flightRead(ctx, rangeCacheKey(key, group, length), nil, r.rangeRead(key, group, start, length))
}

// rangeRead is the shared read of a combined range.
func (r *Reader) rangeRead(key string, group []selectedBlock, start, length int64) flightFunc {
	return func(readCtx context.Context, _ *indexdisk.Waiters) ([]byte, error) {
		// Recheck every block after admission. A flight that just finished
		// may have populated all of this range while we were planning it.
		if cached := r.cachedRange(key, group, length); cached != nil {
			return cached, nil
		}
		data, err := r.Store.GetRange(readCtx, key, start, length)
		if err != nil {
			if errors.Is(err, objectstore.ErrSizeMismatch) {
				r.CorruptReads.Add(1)
			}
			return nil, err
		}
		if int64(len(data)) != length {
			return nil, r.corrupt("Range GET length differs from directory")
		}
		// Verify every selected block of the response before publishing any cache
		// entries or waking followers. Native decoding remains per query.
		for _, selected := range group {
			ref := selected.ref
			offset := ref.Offset - start
			if pack.Sum(data[offset:offset+ref.Length]) != ref.SHA256 {
				return nil, r.corrupt("immutable object checksum mismatch")
			}
		}
		if err := readCtx.Err(); err != nil {
			return nil, err
		}
		for _, selected := range group {
			ref := selected.ref
			offset := ref.Offset - start
			r.cachePut(cacheKey(key, ref.Offset, ref.Length, ref.SHA256), data[offset:offset+ref.Length])
		}
		return data, nil
	}
}

// cachedRange returns the combined range of a group if all its blocks are cached.
// The bytes between the blocks, which nothing reads, are zero.
func (r *Reader) cachedRange(key string, group []selectedBlock, length int64) []byte {
	parts := make([][]byte, len(group))
	for i, selected := range group {
		var ok bool
		if parts[i], ok = r.cacheGet(blockCacheKey(key, selected.ref)); !ok {
			return nil
		}
	}
	out := make([]byte, length)
	for i, selected := range group {
		copy(out[selected.ref.Offset-group[0].ref.Offset:], parts[i])
	}
	return out
}

// loadGroup decodes each block of a group from raw, the bytes from the first to
// the last block of the group, and appends the blocks with rows in committed coverage to result.
func loadGroup(ctx context.Context, result []storage.MetricBlock, idx *pack.Index, group []selectedBlock, raw []byte) ([]storage.MetricBlock, error) {
	start := group[0].ref.Offset
	for _, selected := range group {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ref := selected.ref
		offset := ref.Offset - start
		data := raw[offset : offset+ref.Length]
		// LoadBlock verifies each original checksum and native payload,
		// then clips to committed coverage. A combined checksum is not a
		// substitute, and any bad block discards the entire query result.
		mb, err := pack.LoadBlock(idx, selected.series, selected.block, data)
		if err != nil {
			return nil, err
		}
		if mb != nil {
			result = append(result, *mb)
		}
	}
	return result, nil
}

type selectedPack struct {
	diskKey    indexdisk.Key
	Start, End int64
	Ref        catalog.PackRef
}

func (r *Reader) selectPacks(ctx context.Context, tenant string, sq *storage.SearchQuery, matcher *gateway.Matcher, limit int64) ([]selectedPack, int64, error) {
	var out []selectedPack
	state, err := r.CatalogStatus(ctx)
	if err != nil {
		return nil, 0, err
	}
	start := max(sq.MinTimestamp, r.CoverageStart)
	end := sq.MaxTimestamp
	if end < math.MaxInt64 {
		end++
	}
	// A committed half-open window can never contain MaxInt64 itself. Metadata
	// requests commonly use that inclusive upper bound; avoid overflowing it.
	if start >= end {
		return nil, repositoryCoverage(state)[tenant], nil
	}
	plan, err := r.Repository.Select(ctx, catalog.Selection{
		Tenant: tenant, Query: matcher.KnownValues(), Start: start, End: end, MaxPlanBytes: min(limit, 16<<20),
	})
	if err != nil {
		return nil, 0, err
	}
	if plan.ID != state.ID {
		return nil, 0, errors.New("catalog identity changed during selection")
	}
	b := state.Blob
	scope := indexdisk.Scope{StoreType: b.Type, Path: b.Path, Endpoint: b.Endpoint, Region: b.Region, Bucket: b.Bucket, Prefix: b.Prefix, CatalogID: plan.ID, Tenant: tenant, Format: pack.FormatVersion}
	for _, window := range plan.Windows {
		scope.Generation, scope.SourceID = window.Generation, window.SourceID
		for _, ref := range window.Packs {
			entry := selectedPack{Start: window.Start, End: window.End, Ref: ref}
			if r.Disk != nil {
				entry.diskKey, err = scope.Key(ref.IndexKey, ref.IndexBytes, ref.IndexSHA256)
				if err != nil {
					return nil, 0, err
				}
			}
			out = append(out, entry)
		}
	}
	return out, plan.CoverageEnd, nil
}
