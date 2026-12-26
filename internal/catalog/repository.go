package catalog

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

const (
	SQLiteSchemaVersion     = 6
	SQLiteFile              = "catalog.db"
	MaxPacksPerWindow       = 1024
	SQLiteMaxPacksPerWindow = MaxPacksPerWindow
)

// BlobLocator pins the location of relative object keys without storing secrets.
type BlobLocator struct {
	Type     string `json:"type"`
	Path     string `json:"path,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	Region   string `json:"region,omitempty"`
	Bucket   string `json:"bucket,omitempty"`
	Prefix   string `json:"prefix,omitempty"`
}

// NormalizeBlobLocator applies the same S3 defaults and key rules as BlobStore.
// Local paths are absolute so changing the working directory cannot retarget keys.
func NormalizeBlobLocator(b BlobLocator) (BlobLocator, error) {
	var err error
	switch b.Type {
	case "local":
		b, err = normalizeLocalLocator(b)
	case "s3":
		b, err = normalizeS3Locator(b)
	default:
		return b, errors.New("blob locator type must be local or s3")
	}
	if err != nil {
		return b, err
	}
	encoded, _ := json.Marshal(b)
	if len(encoded) > 16<<10 {
		return b, errors.New("blob locator is too large")
	}
	return b, nil
}

func normalizeLocalLocator(b BlobLocator) (BlobLocator, error) {
	if b.Path == "" || b.Endpoint != "" || b.Region != "" || b.Bucket != "" || b.Prefix != "" {
		return b, errors.New("local blob locator requires only a path")
	}
	p, err := filepath.Abs(b.Path)
	if err != nil {
		return b, err
	}
	b.Path = filepath.Clean(p)
	return b, nil
}

// normalizeS3Locator applies the default region and trims the trailing
// slashes of the prefix and endpoint.
func normalizeS3Locator(b BlobLocator) (BlobLocator, error) {
	if b.Path != "" || b.Bucket == "" || strings.ContainsAny(b.Bucket, "/\\\r\n\x00") {
		return b, errors.New("invalid S3 blob locator")
	}
	if b.Region == "" {
		b.Region = "us-east-1"
	}
	if b.Prefix != "" {
		b.Prefix = strings.TrimSuffix(b.Prefix, "/")
		if err := validateS3Prefix(b.Prefix); err != nil {
			return b, err
		}
	}
	endpoint, err := normalizeS3Endpoint(b.Endpoint)
	if err != nil {
		return b, err
	}
	b.Endpoint = endpoint
	return b, nil
}

func normalizeS3Endpoint(endpoint string) (string, error) {
	if endpoint == "" {
		return "", nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New("invalid S3 endpoint")
	}
	return strings.TrimSuffix(endpoint, "/"), nil
}

// validateS3Prefix requires a clean relative key prefix without hidden components.
func validateS3Prefix(prefix string) error {
	if prefix == "" || len(prefix) > 1024 || strings.HasPrefix(prefix, "/") || path.Clean(prefix) != prefix || strings.ContainsAny(prefix, "\\\x00\r\n") {
		return errors.New("invalid S3 prefix")
	}
	for _, part := range strings.Split(prefix, "/") {
		if strings.HasPrefix(part, ".") {
			return errors.New("invalid S3 prefix component")
		}
	}
	return nil
}

// StreamCoverage is the committed range [Start,End) of one stream. Start is
// the coverage origin until Cold retention retires the oldest windows.
type StreamCoverage struct {
	Tenant   string `json:"tenant"`
	SourceID string `json:"source_id"`
	End      int64  `json:"end_ms"`
	Start    int64  `json:"start_ms"`
}

// validStreamCoverage requires an aligned range inside the contract.
func validStreamCoverage(c Contract, s StreamCoverage) bool {
	return s.Start >= c.CoverageStart && s.End >= s.Start && (s.Start-c.CoverageStart)%c.WindowMS == 0 && (s.End-c.CoverageStart)%c.WindowMS == 0
}

// Repository owns initialized publication metadata independently of blob storage.
// Implementations pin catalog identity and return consistent, bounded selections.
// Publication callers must verify source completeness and uploaded objects first.
// Close belongs to the runtime owner, not individual readers or archive passes.
type Repository interface {
	Status(context.Context) (Status, error)
	PublishWindow(context.Context, uint64, Publication) (uint64, error)
	Select(context.Context, Selection) (QueryPlan, error)
	ObjectLedger
	MultipartLedger
	Retainer
	Close() error
}

var _ Repository = (*SQLite)(nil)

// Status describes one consistent snapshot of an initialized catalog.
type Status struct {
	SchemaVersion int    `json:"schema_version"`
	VMVersion     string `json:"vm_version"`
	ID            string `json:"id"`
	Generation    uint64 `json:"generation"`
	// RetiredWindows counts published windows that Cold retention removed;
	// Generation counts every publication, retired or not.
	RetiredWindows uint64           `json:"retired_windows"`
	Contract       Contract         `json:"contract"`
	Blob           BlobLocator      `json:"blob"`
	Coverage       []StreamCoverage `json:"coverage"`
}

// SQLiteStatus is retained for SQLite maintenance and backup compatibility.
type SQLiteStatus = Status

type PackRef struct {
	DataKey     string `json:"data_key"`
	IndexKey    string `json:"index_key"`
	DataSHA256  string `json:"data_sha256"`
	IndexSHA256 string `json:"index_sha256"`
	DataBytes   int64  `json:"data_bytes"`
	IndexBytes  int64  `json:"index_bytes"`
	// Names is absent from the digest of a window whose packs do not record it.
	Names NameRange `json:"names,omitzero"`
}

// Publication is one complete logical window for one configured stream. An
// empty pack list records a successfully verified empty window.
type Publication struct {
	Tenant   string    `json:"tenant"`
	SourceID string    `json:"source_id"`
	Start    int64     `json:"start_ms"`
	End      int64     `json:"end_ms"`
	Packs    []PackRef `json:"packs"`
}

type Window struct {
	Publication
	Generation uint64 `json:"generation"`
}

// Selection uses a half-open interval and finite plan limits. Zero limits select
// the defaults. MaxPlanBytes bounds descriptor size, not the process's total RAM.
type Selection struct {
	Tenant   string
	SourceID string
	// Query has the known label values of each alternative of a query. The
	// selection leaves out the shards that cannot have a series with them, and
	// does not check that their windows are there; CoverageEnd includes them.
	// It also leaves out the packs whose recorded names exclude those of the
	// query; MaxPacks bounds the others, and MaxPlanBytes all of them.
	// Without a query all shards and packs are selected.
	Query        []seriesgroup.Values
	Start, End   int64
	MaxWindows   int
	MaxPacks     int
	MaxPlanBytes int64
}

// QueryPlan is a snapshot of immutable references; no database transaction stays
// open while the caller reads object data. Windows are ordered by source/time.
type QueryPlan struct {
	ID          string   `json:"id"`
	Generation  uint64   `json:"generation"`
	CoverageEnd int64    `json:"coverage_end_ms"`
	Windows     []Window `json:"windows"`
}

func validatePublication(c Contract, p Publication) (string, error) {
	if !contractHasStream(c, p.Tenant, p.SourceID) {
		return "", fmt.Errorf("%w: tenant/source is not configured", ErrInvalidPublication)
	}
	if p.Start < c.CoverageStart || p.Start < 0 || p.End <= p.Start || p.End-p.Start != c.WindowMS || (p.Start-c.CoverageStart)%c.WindowMS != 0 {
		return "", fmt.Errorf("%w: expected one aligned contract window", ErrInvalidPublication)
	}
	if err := validatePublicationPacks(p.Tenant, p.Packs); err != nil {
		return "", err
	}
	p.Packs = append([]PackRef{}, p.Packs...)
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return pack.Sum(b), nil
}

func contractHasStream(c Contract, tenant, sourceID string) bool {
	foundTenant, foundSource := false, false
	for _, t := range c.Tenants {
		foundTenant = foundTenant || t == tenant
	}
	for _, s := range c.Sources {
		foundSource = foundSource || s.ID == sourceID
	}
	return foundTenant && foundSource
}

func validatePublicationPacks(tenant string, packs []PackRef) error {
	if len(packs) > MaxPacksPerWindow {
		return fmt.Errorf("%w: window has too many packs", ErrInvalidPublication)
	}
	keys := make(map[string]bool, len(packs)*2)
	prefix := "tenants/" + tenant + "/"
	for _, ref := range packs {
		if !validObjectKey(ref.DataKey, prefix) || !validObjectKey(ref.IndexKey, prefix) || ref.DataKey == ref.IndexKey || keys[ref.DataKey] || keys[ref.IndexKey] {
			return fmt.Errorf("%w: invalid or repeated pack key", ErrInvalidPublication)
		}
		keys[ref.DataKey], keys[ref.IndexKey] = true, true
		// A window that an earlier release imported from a JSON v2 catalog can
		// reference a zero-byte data pack.
		if !validHash(ref.DataSHA256) || !validHash(ref.IndexSHA256) || ref.DataBytes < 0 || ref.DataBytes > 64<<20 || ref.IndexBytes <= 0 || ref.IndexBytes > 16<<20 {
			return fmt.Errorf("%w: invalid pack size or checksum", ErrInvalidPublication)
		}
		if !ref.Names.valid() {
			return fmt.Errorf("%w: invalid metric names of a pack", ErrInvalidPublication)
		}
	}
	return nil
}

func decodeStrictJSON(b []byte, target any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("trailing catalog metadata")
	}
	return nil
}

// populateStatusMetadata validates the identity, generation, contract, and blob
// locator decoded from a catalog_state row.
func populateStatusMetadata(out *Status, expectedID string, version int, generation, retired int64, cb, bb []byte, upgradeHint string) error {
	if out.SchemaVersion != version || out.VMVersion != pack.VMVersion {
		return fmt.Errorf("unsupported catalog schema %d or VM version %s; %s", out.SchemaVersion, out.VMVersion, upgradeHint)
	}
	if out.ID != expectedID || !validID(out.ID) || generation < 0 || retired < 0 || retired > generation {
		return errors.New("invalid catalog identity or generation")
	}
	out.Generation, out.RetiredWindows = uint64(generation), uint64(retired)
	var err error
	if out.Contract, err = decodeContract(cb); err != nil {
		return err
	}
	if err := decodeStrictJSON(bb, &out.Blob); err != nil {
		return err
	}
	normalized, err := NormalizeBlobLocator(out.Blob)
	if err != nil || normalized != out.Blob {
		return errors.New("invalid stored blob locator")
	}
	return nil
}

// scanCoverageRows scans coverage rows ordered by tenant, source_id and
// requires every stream of contract to be present, unique, and valid.
func scanCoverageRows(rows *sql.Rows, contract Contract, hasStart bool) ([]StreamCoverage, error) {
	expected := make(map[string]bool, len(contract.Tenants)*len(contract.Sources))
	for _, tenant := range contract.Tenants {
		for _, source := range contract.Sources {
			expected[tenant+"\x00"+source.ID] = true
		}
	}
	var out []StreamCoverage
	for rows.Next() {
		var c StreamCoverage
		if err := rows.Scan(&c.Tenant, &c.SourceID, &c.End, &c.Start); err != nil {
			return nil, err
		}
		if !hasStart {
			c.Start = contract.CoverageStart
		}
		key := c.Tenant + "\x00" + c.SourceID
		if !expected[key] || !validStreamCoverage(contract, c) {
			return nil, errors.New("invalid stream coverage")
		}
		delete(expected, key)
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(expected) != 0 {
		return nil, errors.New("missing configured stream coverage")
	}
	// Byte order, whatever the collation of the database that sorted the rows:
	// the PostgreSQL import compares this list with the SQLite source's.
	slices.SortFunc(out, func(a, b StreamCoverage) int {
		return cmp.Or(strings.Compare(a.Tenant, b.Tenant), strings.Compare(a.SourceID, b.SourceID))
	})
	return out, nil
}

func scanRetiredWindows(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]retiredWindow, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []retiredWindow
	for rows.Next() {
		var w retiredWindow
		if err = rows.Scan(&w.id, &w.tenant, &w.sourceID, &w.start, &w.end); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func normalizeSelection(s Selection) (Selection, error) {
	if s.Start < 0 || s.End <= s.Start {
		return s, errors.New("selection requires a nonnegative half-open interval")
	}
	if s.MaxWindows == 0 {
		s.MaxWindows = 4096
	}
	if s.MaxPacks == 0 {
		s.MaxPacks = 4096
	}
	if s.MaxPlanBytes == 0 {
		s.MaxPlanBytes = 16 << 20
	}
	if s.MaxWindows < 1 || s.MaxWindows > 100000 || s.MaxPacks < 1 || s.MaxPacks > 100000 || s.MaxPlanBytes < 1 || s.MaxPlanBytes > 64<<20 {
		return s, errors.New("selection limits outside supported bounds")
	}
	return s, nil
}

// tenantCoverageEnd returns the coverage end of the tenant's least advanced
// stream, or MaxInt64 when the tenant has no stream.
func tenantCoverageEnd(coverage []StreamCoverage, tenant string) int64 {
	end := int64(math.MaxInt64)
	for _, c := range coverage {
		if c.Tenant == tenant && c.End < end {
			end = c.End
		}
	}
	return end
}

// windowRange returns the clamped selection start and the largest window start
// that can overlap [sel.Start, sel.End). Because windows are half-open
// [start,end), a window overlaps iff start <= sel.End-1 and end > sel.Start.
func windowRange(sel Selection, c Contract) (selStart, upper int64, ok bool) {
	selStart = max(sel.Start, c.CoverageStart)
	if selStart >= sel.End {
		return 0, 0, false
	}
	return selStart, sel.End - 1, true
}

// planReader builds one query plan in a repository's read transaction. It
// charges the selected windows and pack references against the selection's
// window, pack and plan byte limits. Each repository supplies its own queries.
type planReader struct {
	tx    *sql.Tx
	sel   Selection
	state Status
	// sources are those that the selection reads, in the contract's order.
	sources []Source
	// names are those that the query lists, if namesKnown.
	names      []string
	namesKnown bool
	planBytes  int64
	// packCount is the number of packs of the selected windows, and kept that of
	// the packs that are not left out.
	packCount, kept int
	// selected is in the order of the contract's sources, and of the start in
	// each source, once build has checked it.
	selected []selectedWindow
}

// selectedWindow is a stored window whose pack references are not loaded yet.
// digest is the stored publication digest, if the repository reads it.
type selectedWindow struct {
	id     int64
	count  int
	digest string
	window Window
}

func newPlanReader(tx *sql.Tx, sel Selection, state Status) *planReader {
	names, known := queryNames(sel.Query)
	return &planReader{tx: tx, sel: sel, state: state, sources: state.Contract.selectedSources(sel), names: names, namesKnown: known, planBytes: 128}
}

// build executes the shared selection flow across sources and windows using
// repository-supplied window and pack queries.
func (p *planReader) build(
	ctx context.Context,
	selectWindows func(ctx context.Context, plan *planReader, selStart, upper int64) (*sql.Rows, error),
	selectPacks func(ctx context.Context, plan *planReader) (*sql.Rows, error),
	verifyDigest bool,
) (QueryPlan, error) {
	out := QueryPlan{
		ID:          p.state.ID,
		Generation:  p.state.Generation,
		CoverageEnd: tenantCoverageEnd(p.state.Coverage, p.sel.Tenant),
	}
	if out.CoverageEnd == math.MaxInt64 {
		return out, errors.New("tenant is not configured")
	}
	if p.sel.SourceID != "" && !contractHasStream(p.state.Contract, p.sel.Tenant, p.sel.SourceID) {
		return out, errors.New("source is not configured")
	}
	if err := p.load(ctx, selectWindows, selectPacks); err != nil {
		return out, err
	}
	for _, v := range p.selected {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		digest, err := p.checkPacks(v)
		if err != nil {
			return out, err
		}
		if verifyDigest && digest != v.digest {
			return out, errors.New("stored publication digest differs")
		}
		if err := p.leaveOutPacks(&v.window); err != nil {
			return out, err
		}
		out.Windows = append(out.Windows, v.window)
	}
	if p.planBytes > p.sel.MaxPlanBytes {
		return out, querylimit.Errorf(querylimit.CatalogPlan, "query catalog plan byte limit exceeded")
	}
	return out, nil
}

// leaveOutPacks removes the packs of a checked window that cannot have a series of
// the query, and charges the others against the pack limit.
func (p *planReader) leaveOutPacks(w *Window) error {
	if p.namesKnown {
		remaining := slices.DeleteFunc(w.Packs, func(ref PackRef) bool { return !ref.Names.mayHold(p.names) })
		// The plan must not retain the memory of the packs that are left out.
		w.Packs = append([]PackRef{}, remaining...)
	}
	p.kept += len(w.Packs)
	if p.kept > p.sel.MaxPacks {
		return errPackLimit()
	}
	return nil
}

func errPackLimit() error {
	return querylimit.Errorf(querylimit.CatalogPlan, "query catalog pack limit exceeded")
}

// load reads the selected windows and then their pack references.
func (p *planReader) load(
	ctx context.Context,
	selectWindows func(ctx context.Context, plan *planReader, selStart, upper int64) (*sql.Rows, error),
	selectPacks func(ctx context.Context, plan *planReader) (*sql.Rows, error),
) error {
	selStart, upper, ok := windowRange(p.sel, p.state.Contract)
	// Most queries need only samples that Hot still has.
	if !ok || !p.anyCoverageAfter(selStart) {
		return nil
	}
	rows, err := selectWindows(ctx, p, selStart, upper)
	if err != nil {
		return err
	}
	if err := p.readWindows(rows); err != nil {
		return err
	}
	if err := p.checkSources(); err != nil || len(p.selected) == 0 {
		return err
	}
	for _, v := range p.selected {
		if err := p.reservePacks(v.count); err != nil {
			return err
		}
	}
	if rows, err = selectPacks(ctx, p); err != nil {
		return err
	}
	return p.readPacks(rows)
}

// windowLimit bounds a window query to one row more than the plan can hold, so
// that a plan over the window limit is detected.
func (p *planReader) windowLimit() int { return p.sel.MaxWindows + 1 }

// anyCoverageAfter reports whether a selected stream has archived anything after
// a time.
func (p *planReader) anyCoverageAfter(ms int64) bool {
	return slices.ContainsFunc(p.state.Coverage, func(c StreamCoverage) bool {
		return c.Tenant == p.sel.Tenant && c.End > ms && slices.ContainsFunc(p.sources, func(s Source) bool { return s.ID == c.SourceID })
	})
}

// sourceIDs returns the IDs of the sources that the selection reads.
func (p *planReader) sourceIDs() []string {
	ids := make([]string, len(p.sources))
	for i, s := range p.sources {
		ids[i] = s.ID
	}
	return ids
}

// readWindows adds the rows of a window query, in any order, to the plan.
func (p *planReader) readWindows(rows *sql.Rows) error {
	defer rows.Close()
	for rows.Next() {
		var v selectedWindow
		var generation int64
		if err := rows.Scan(&v.id, &v.window.SourceID, &v.window.Start, &v.window.End, &generation, &v.count, &v.digest); err != nil {
			return err
		}
		v.window.Tenant = p.sel.Tenant
		if err := p.addWindow(v, generation); err != nil {
			return err
		}
	}
	return rows.Err()
}

// checkSources orders the selected windows and requires those of each source to
// cover its part of the selection. The order is made here, because that of a
// text column depends on the collation of the database.
func (p *planReader) checkSources() error {
	bySource := make(map[string][]selectedWindow, len(p.sources))
	for _, v := range p.selected {
		bySource[v.window.SourceID] = append(bySource[v.window.SourceID], v)
	}
	ordered := make([]selectedWindow, 0, len(p.selected))
	for _, source := range p.sources {
		windows := bySource[source.ID]
		slices.SortFunc(windows, func(a, b selectedWindow) int { return cmp.Compare(a.window.Start, b.window.Start) })
		if err := p.checkCoverage(source.ID, windows); err != nil {
			return err
		}
		ordered = append(ordered, windows...)
	}
	if len(ordered) != len(p.selected) {
		return errors.New("stored window of an unknown source")
	}
	p.selected = ordered
	return nil
}

// windowIDs returns the row IDs of the selected windows.
func (p *planReader) windowIDs() []int64 {
	ids := make([]int64, len(p.selected))
	for i, v := range p.selected {
		ids[i] = v.id
	}
	return ids
}

// addWindow validates a stored window or compacted span and adds it to the plan
// within the window and plan byte limits.
func (p *planReader) addWindow(v selectedWindow, generation int64) error {
	span := v.window.End - v.window.Start
	if generation < 1 || generation > int64(p.state.Generation) || v.count < 0 || v.count > MaxPacksPerWindow || span <= 0 || span%p.state.Contract.WindowMS != 0 {
		return errors.New("invalid stored window")
	}
	v.window.Generation = uint64(generation)
	p.planBytes += 256 + int64(len(p.sel.Tenant)+len(v.window.SourceID))
	if len(p.selected) >= p.sel.MaxWindows || p.planBytes > p.sel.MaxPlanBytes {
		return querylimit.Errorf(querylimit.CatalogPlan, "query catalog plan limit exceeded")
	}
	p.selected = append(p.selected, v)
	return nil
}

// packRowBytes is the least that a pack is charged against the plan byte limit.
const packRowBytes = 256

// reservePacks refuses, before the packs are read, those that exceed the byte limit
// or, if no pack can be left out, the pack limit.
func (p *planReader) reservePacks(count int) error {
	p.packCount += count
	if !p.namesKnown && p.packCount > p.sel.MaxPacks {
		return errPackLimit()
	}
	if int64(p.packCount)*packRowBytes > p.sel.MaxPlanBytes-p.planBytes {
		return querylimit.Errorf(querylimit.CatalogPlan, "query catalog plan byte limit exceeded")
	}
	return nil
}

// readPacks sets the pack references of the selected windows from rows, which
// must list those of each window in ordinal order, within the plan byte limit.
func (p *planReader) readPacks(rows *sql.Rows) error {
	defer rows.Close()
	byID := make(map[int64]*selectedWindow, len(p.selected))
	for i := range p.selected {
		v := &p.selected[i]
		v.window.Packs = []PackRef{}
		byID[v.id] = v
	}
	for rows.Next() {
		var id int64
		var ordinal int
		var ref PackRef
		if err := rows.Scan(append([]any{&id, &ordinal}, ref.targets()...)...); err != nil {
			return err
		}
		v := byID[id]
		if v == nil || ordinal != len(v.window.Packs) || ordinal >= v.count {
			return errors.New("invalid stored pack order/count")
		}
		p.planBytes += packRowBytes + int64(len(ref.DataKey)+len(ref.IndexKey)+len(ref.DataSHA256)+len(ref.IndexSHA256)+len(ref.Names.Min)+len(ref.Names.Max))
		if p.planBytes > p.sel.MaxPlanBytes {
			return querylimit.Errorf(querylimit.CatalogPlan, "query catalog plan byte limit exceeded")
		}
		v.window.Packs = append(v.window.Packs, ref)
	}
	return rows.Err()
}

// checkPacks requires a loaded window to have all of its pack references and
// to form a valid single or compacted window, whose digest it returns.
func (p *planReader) checkPacks(v selectedWindow) (string, error) {
	if len(v.window.Packs) != v.count {
		return "", errors.New("stored window is missing pack references")
	}
	return validateWindow(p.state.Contract, v.window.Publication)
}
