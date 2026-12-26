package archive

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// stageVerifiedPacks holds one pack at a time, for a divided window also those that
// wait in packJoiner, and one bounded expected-sample map for each export. Objects staged before source completion remain invisible
// until the caller atomically publishes every reference and the coverage window.
// Each pack's keys are recorded in the ledger before its upload, so that the
// objects of an attempt that never publishes can be collected.
type packLedgerHooks struct {
	recordPending func(context.Context, []catalog.PendingObject) error
	recordUpload  func(context.Context, string, string) error
}

func newPackLedgerHooks(ledger catalog.ObjectLedger, tenant string) packLedgerHooks {
	if ledger == nil {
		return packLedgerHooks{}
	}
	hooks := packLedgerHooks{
		recordPending: func(ctx context.Context, objects []catalog.PendingObject) error {
			return ledger.RecordPendingObjects(ctx, tenant, objects)
		},
	}
	if mp, ok := ledger.(catalog.MultipartLedger); ok {
		hooks.recordUpload = mp.RecordMultipartUpload
	}
	return hooks
}

func stageVerifiedPacks(ctx context.Context, blobs objectstore.BlobStore, ledger catalog.ObjectLedger, cfg Config, source Source, tenant pack.Tenant, start, end int64) ([]catalog.PackRef, windowBuild, error) {
	// staged holds the packs of the current attempt of one group. Those of an
	// attempt that is not kept stay unreferenced.
	refs, staged := []catalog.PackRef{}, []catalog.PackRef(nil)
	hooks := newPackLedgerHooks(ledger, tenant.String())
	defer cfg.Memory.setWaiting(0)
	joiner := &packJoiner{limits: cfg.PackLimits, memory: cfg.Memory, next: packSink{
		begin: func(bool) { staged = nil },
		emit: func(idx *pack.Index, data []byte) error {
			ref, err := uploadPack(ctx, blobs, hooks, cfg, idx, data)
			if err != nil {
				return err
			}
			staged = append(staged, ref)
			return nil
		},
		keep: func() error {
			refs, staged = append(refs, staged...), nil
			return nil
		},
	}}
	build, err := buildVerifiedPacks(ctx, cfg, source, tenant, start, end, joiner.sink())
	if err == nil {
		err = joiner.finish()
	}
	if err != nil {
		return nil, build, err
	}
	return refs, build, nil
}

// windowBuild describes the verified packs of one window.
type windowBuild struct {
	stats pack.BuildStats
	// samples counts the deduplicated samples that the source confirmed.
	samples uint64
	// rawBytes is the smallest size that the raw verification response can
	// have. Only a normalized build knows it.
	rawBytes int64
	// normalized reports that the packs hold clipped, deduplicated blocks.
	normalized bool
	// fallback reports that normalization was attempted first and failed
	// with pack.ErrNotNormalizable.
	fallback bool
	// packs counts the emitted packs, before small ones are joined.
	packs int
	// series counts the series of the packs.
	series int
	// groups counts the groups of series that the window was built from.
	groups int
	// exports counts the groups that were exported, also those that were
	// split.
	exports int
	// countBytes estimates the size of the largest count response.
	countBytes int64
	// load is the largest share of a limit that one group used.
	load float64
}

// buildGroup builds and verifies the packs of one group of the series of a
// window: at most maxPacks. With normalization, a group that the builder does
// not normalize is exported again and archived with its exported blocks
// unchanged, so that unusual series do not stop the coverage of their stream
// (ADR 0021). The builder decides that before it emits a pack, so the first
// attempt has staged nothing. A group whose export exceeds the limits of the
// exported form is not exported again. Without fallback the group is not
// either, and the error matches errMergedNotNormalizable. The sink keeps nothing
// here.
func buildGroup(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, start, end int64, maxPacks int, fallback bool, sink packSink) (windowBuild, error) {
	sink.begin(len(group) == 0)
	if cfg.Normalization == NormalizeOff {
		return buildAttempt(ctx, cfg, source, tenant, group, start, end, maxPacks, false, sink.emit)
	}
	build, err := buildAttempt(ctx, cfg, source, tenant, group, start, end, maxPacks, true, sink.emit)
	if !errors.Is(err, pack.ErrNotNormalizable) {
		return build, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return build, ctxErr
	}
	if !fallback {
		return build, fmt.Errorf("%w: %w", errMergedNotNormalizable, err)
	}
	// The exported form counts every exported row and byte, and emits packs
	// before it reaches a limit. The export was read to its end, so a window
	// that exceeds them fails here, without a second export and without
	// objects.
	limits, limitsErr := pack.EffectiveLimits(cfg.PackLimits)
	if limitsErr != nil {
		return build, limitsErr
	}
	if errors.Is(err, pack.ErrPackLimit) && (build.stats.PhysicalSamples > cfg.MaxSamples || build.stats.NativeInputBytes > limits.MaxInputBytes) {
		// Parts of the group would not need fewer packs.
		return build, fmt.Errorf("the export also exceeds the limits of the exported form: %w", err)
	}
	if build.stats.PhysicalSamples > cfg.MaxSamples || build.stats.NativeInputBytes > limits.MaxInputBytes {
		return build, fmt.Errorf("%w: the window is not normalizable, and its export of %d physical samples and %d bytes exceeds the limits of the exported form (%d and %d): %w", pack.ErrTooLarge, build.stats.PhysicalSamples, build.stats.NativeInputBytes, cfg.MaxSamples, limits.MaxInputBytes, err)
	}
	slog.Warn("archive window is not normalizable; archiving its exported blocks unchanged", "tenant", tenant.String(), "source", source.ID, "start_ms", start, "end_ms", end, "error", err)
	sink.begin(len(group) == 0)
	build, err = buildAttempt(ctx, cfg, source, tenant, group, start, end, maxPacks, false, sink.emit)
	build.fallback = true
	return build, err
}

// buildAttempt exports one group, builds its packs in the selected form and
// runs the independent checks against the source on the samples that the
// packs hold.
func buildAttempt(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, start, end int64, maxPacks int, normalize bool, emit func(*pack.Index, []byte) error) (windowBuild, error) {
	build := windowBuild{normalized: normalize}
	resp, err := openNativeExport(ctx, cfg, source, tenant, group, start, end)
	if err != nil {
		return build, err
	}
	defer resp.Body.Close()
	verifier := newWindowVerifier(cfg.Memory, group, start, end)
	defer cfg.Memory.setVerifier(0)
	verified := func(idx *pack.Index, data []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := verifier.addPack(idx, data); err != nil {
			return err
		}
		build.packs++
		build.series = len(verifier.names)
		return emit(idx, data)
	}
	body := contextReader{ctx, resp.Body}
	if normalize {
		defer cfg.Memory.setNormalizer(0)
		// The size of the raw response is known before the first upload, so
		// that a window that is too large to verify leaves no objects.
		size := rawResponseSize{limit: maxOracleBytes}
		observer := pack.NormalizerObserver{Retained: cfg.Memory.setNormalizer, Series: size.add}
		build.stats, err = pack.BuildNormalizedPacks(body, tenant, start, end, cfg.PackLimits, maxPacks, cfg.MaxSamples, observer, verified)
		build.rawBytes = size.bytes
	} else {
		build.stats, err = pack.BuildPacksMeasured(body, tenant, start, end, cfg.PackLimits, maxPacks, cfg.MaxSamples, verified)
	}
	if err != nil {
		return build, fmt.Errorf("export tenant %s source %s: %w", tenant.String(), source.ID, err)
	}
	verifier.deduplicate()
	build.samples, err = verifySamples(ctx, cfg, source, tenant, group, start, end, verifier.samples)
	if err != nil {
		return build, err
	}
	build.countBytes = verifier.countBytes
	if normalize {
		if err := checkNormalizedRows(build.stats.StoredSamples, build.samples); err != nil {
			return build, fmt.Errorf("tenant %s source %s: %w", tenant.String(), source.ID, err)
		}
	}
	return build, nil
}

// checkNormalizedRows fails a normalized window whose packs do not hold
// exactly the samples that the source confirmed: a row outside the window or
// a second row of one timestamp is a defect.
func checkNormalizedRows(stored int, confirmed uint64) error {
	if stored < 0 || uint64(stored) != confirmed {
		return mismatchf("normalized packs hold %d rows, but the source confirmed %d samples", stored, confirmed)
	}
	return nil
}

// windowVerifier collects the samples that the packs of one group hold, as
// the expected result of the independent checks against the source. It
// reports the memory that it retains to memory.
type windowVerifier struct {
	memory     *MemoryStats
	group      seriesgroup.Group
	start, end int64
	samples    map[string][]sample
	names      map[string]string
	bytes      int64
	// countBytes estimates the response with one count for each series.
	countBytes int64
}

// countSeriesOverhead is about what a count response has for each series besides
// its labels.
const countSeriesOverhead = 48

func newWindowVerifier(memory *MemoryStats, group seriesgroup.Group, start, end int64) *windowVerifier {
	return &windowVerifier{memory: memory, group: group, start: start, end: end, samples: map[string][]sample{}, names: map[string]string{}}
}

// addPack adds the samples of every block of one pack.
func (v *windowVerifier) addPack(idx *pack.Index, data []byte) error {
	for si, series := range idx.Series {
		key, err := v.addSeries(series)
		if err != nil {
			return err
		}
		for bi, block := range series.Blocks {
			if err := v.addBlock(idx, si, bi, key, data[block.Offset:block.Offset+block.Length]); err != nil {
				return err
			}
		}
	}
	return nil
}

// addSeries returns the sample key of a series, and records the native name
// of a series whose key it has not seen before. A series outside the group is
// an error. As each series is in one group only, this also excludes a series
// that is in the packs of two groups.
func (v *windowVerifier) addSeries(series pack.Series) (string, error) {
	if !v.group.Matches(series.Labels) {
		return "", mismatch("the source exported a series outside the selected group")
	}
	keyBytes, _ := json.Marshal(series.Labels)
	key := string(keyBytes)
	previous, exists := v.names[key]
	if exists && previous != string(series.NativeName) {
		return "", errors.New("inconsistent native name ordering across packs")
	}
	if !exists {
		// Each map can retain its own equal key across pack boundaries.
		// Charge both, the native name and map/slice header allowances.
		// Values use actual slice capacity in addBlock.
		v.bytes += int64(2*len(key)+len(series.NativeName)) + 256
		v.names[key] = string(series.NativeName)
		v.countBytes += int64(len(key)) + countSeriesOverhead
		v.memory.setVerifier(v.bytes)
	}
	return key, nil
}

// addBlock adds the samples of one block that are inside the window.
func (v *windowVerifier) addBlock(idx *pack.Index, si, bi int, key string, data []byte) error {
	ts, vs, ok, err := loadBlockRows(idx, si, bi, data, v.start, v.end)
	if err != nil || !ok {
		return err
	}
	rows := v.samples[key]
	previousCapacity := cap(rows)
	rows, err = appendSamples(rows, ts, vs)
	if err != nil {
		return err
	}
	v.samples[key] = rows
	v.bytes += int64(cap(rows)-previousCapacity) * 16
	v.memory.setVerifier(v.bytes)
	return nil
}

// deduplicate applies the pinned VM deduplicator to each series. It must see
// every physical sample for a series, including conflicts and stale markers
// separated by pack boundaries.
func (v *windowVerifier) deduplicate() {
	for key, rows := range v.samples {
		v.memory.setVerifier(v.bytes + int64(len(rows))*16)
		v.samples[key] = deduplicateSeries(rows)
		v.memory.setVerifier(v.bytes)
	}
}

// verifySamples runs the independent completeness checks of one window
// against the source, and returns the number of samples that they confirmed.
// Both publication backends use the same checks.
func verifySamples(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, start, end int64, samples map[string][]sample) (uint64, error) {
	counts := countsOf(samples)
	if err := verifyRaw(ctx, cfg, source, tenant, group, start, end, samples); err != nil {
		return 0, fmt.Errorf("raw verification tenant %s source %s: %w", tenant.String(), source.ID, err)
	}
	if err := verifyCounts(ctx, cfg, source, tenant, group, start, end, counts); err != nil {
		return 0, fmt.Errorf("verify tenant %s source %s: %w", tenant.String(), source.ID, err)
	}
	if err := hook(cfg, "exported"); err != nil {
		return 0, err
	}
	var total uint64
	for _, count := range counts {
		total += uint64(count.normal + count.stale)
	}
	return total, nil
}

// Check the attempt deadline even when net/http still has buffered input.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// A fresh attempt namespace prevents a retry from modifying published objects.
// hooks.recordPending runs before the first PUT, outside any catalog
// transaction, with the exact lengths that the PUTs will store. When multipart
// upload is used, hooks.recordUpload records the S3 upload ID before the first
// part.
func uploadPack(ctx context.Context, blobs objectstore.BlobStore, hooks packLedgerHooks, cfg Config, idx *pack.Index, data []byte) (catalog.PackRef, error) {
	ref, _, _, err := uploadPackReadBack(ctx, blobs, hooks, cfg, idx, data)
	return ref, err
}

func putObject(ctx context.Context, blobs objectstore.BlobStore, recordUpload func(context.Context, string, string) error, key string, data []byte) error {
	if mp, ok := blobs.(objectstore.MultipartUploader); ok {
		onUploadID := func(uCtx context.Context, uploadID string) error {
			if recordUpload == nil {
				return errors.New("multipart upload requires a catalog object ledger that records upload IDs")
			}
			return recordUpload(uCtx, key, uploadID)
		}
		return mp.PutRecorded(ctx, key, data, onUploadID)
	}
	return blobs.Put(ctx, key, data)
}

func uploadPackReadBack(ctx context.Context, blobs objectstore.BlobStore, hooks packLedgerHooks, cfg Config, idx *pack.Index, data []byte) (catalog.PackRef, []byte, []byte, error) {
	var ref catalog.PackRef
	indexData, encoding, err := pack.EncodeIndex(idx, cfg.PackLimits, cfg.IndexEncoding)
	if err != nil {
		return ref, nil, nil, err
	}
	// The suffix names the encoding for operators. Readers recognize the
	// encoding from the bytes of the object, never from its key.
	suffix := ".json"
	if encoding == pack.IndexEncodingBinary {
		suffix = ".idx"
	}
	packBytes := int64(cap(data)+cap(indexData)) + pack.IndexMemoryEstimate(idx)
	cfg.Memory.setPack(packBytes)
	defer cfg.Memory.setPack(0)
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return ref, nil, nil, fmt.Errorf("allocate unique archive attempt: %w", err)
	}
	prefix := fmt.Sprintf("tenants/%s/attempts/%s/%s", idx.Tenant.String(), hex.EncodeToString(nonce[:]), pack.Sum(indexData))
	ref = catalog.PackRef{
		DataKey: prefix + ".pack", IndexKey: prefix + suffix,
		DataSHA256: pack.Sum(data), IndexSHA256: pack.Sum(indexData),
		DataBytes: int64(len(data)), IndexBytes: int64(len(indexData)),
		Names: catalog.NamesOf(idx.Series),
	}
	if hooks.recordPending == nil {
		return ref, nil, nil, errors.New("record pending objects: missing object ledger")
	}
	if err = hooks.recordPending(ctx, []catalog.PendingObject{{Key: ref.DataKey, Bytes: ref.DataBytes}, {Key: ref.IndexKey, Bytes: ref.IndexBytes}}); err != nil {
		return ref, nil, nil, fmt.Errorf("record pending objects: %w", err)
	}
	if err = putObject(ctx, blobs, hooks.recordUpload, ref.DataKey, data); err != nil {
		return ref, nil, nil, fmt.Errorf("upload payload: %w", err)
	}
	if err = putObject(ctx, blobs, hooks.recordUpload, ref.IndexKey, indexData); err != nil {
		return ref, nil, nil, fmt.Errorf("upload index: %w", err)
	}
	if err = hook(cfg, "uploaded"); err != nil {
		return ref, nil, nil, err
	}
	gotData, err := blobs.Get(ctx, ref.DataKey)
	if err != nil {
		return ref, nil, nil, fmt.Errorf("verify uploaded object: %w", err)
	}
	cfg.Memory.setPack(packBytes + int64(cap(gotData)))
	if !bytes.Equal(gotData, data) {
		return ref, nil, nil, mismatch("uploaded object checksum or length mismatch")
	}
	cfg.Memory.setPack(packBytes)
	gotIndex, err := blobs.Get(ctx, ref.IndexKey)
	if err != nil {
		return ref, nil, nil, fmt.Errorf("verify uploaded object: %w", err)
	}
	cfg.Memory.setPack(packBytes + int64(cap(gotIndex)))
	if !bytes.Equal(gotIndex, indexData) {
		return ref, nil, nil, mismatch("uploaded object checksum or length mismatch")
	}
	cfg.Memory.setPack(packBytes)
	return ref, gotIndex, gotData, nil
}
