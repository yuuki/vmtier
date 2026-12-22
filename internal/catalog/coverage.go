package catalog

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// checkCoverage requires windows, the stored windows of one source that
// overlap the selection in start order, to cover the selection inside the
// stream's committed range [start_ms,end_ms) of the same snapshot. A window
// row that is lost or shortened while the coverage stays would otherwise make
// a query return less without an error (ADR 0036). A window without packs
// covers its range. The range outside the committed one is not required: it
// lies before the stream's origin or retained start, or is not archived yet.
func (p *planReader) checkCoverage(sourceID string, windows []selectedWindow) error {
	stream, ok := findStreamCoverage(p.state.Coverage, p.sel.Tenant, sourceID)
	if !ok {
		return errors.New("missing configured stream coverage")
	}
	covered, end := max(p.sel.Start, stream.Start), min(p.sel.End, stream.End)
	for _, v := range windows {
		if covered >= end || v.window.Start > covered {
			break
		}
		covered = max(covered, v.window.End)
	}
	if covered < end {
		return fmt.Errorf("stored windows of tenant %s source %s are missing at %d inside the committed coverage [%d,%d)", p.sel.Tenant, sourceID, covered, stream.Start, stream.End)
	}
	return nil
}

// findStreamCoverage finds a stream in coverage, which scanCoverageRows sorts
// by tenant and source.
func findStreamCoverage(coverage []StreamCoverage, tenant, sourceID string) (StreamCoverage, bool) {
	i, ok := slices.BinarySearchFunc(coverage, StreamCoverage{Tenant: tenant, SourceID: sourceID}, func(a, b StreamCoverage) int {
		return cmp.Or(strings.Compare(a.Tenant, b.Tenant), strings.Compare(a.SourceID, b.SourceID))
	})
	if !ok {
		return StreamCoverage{}, false
	}
	return coverage[i], true
}
