package archive

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/querylimit"
)

// searchCatalog serves Select from memory. It refuses a selection of more than
// maxPacks packs as a catalog does.
type searchCatalog struct {
	catalog.Repository
	windows  map[string][]catalog.Window
	maxPacks int
}

func (f *searchCatalog) Select(_ context.Context, s catalog.Selection) (catalog.QueryPlan, error) {
	var plan catalog.QueryPlan
	packs := 0
	for _, w := range f.windows[s.Tenant+"/"+s.SourceID] {
		if w.End > s.Start && w.Start < s.End {
			plan.Windows = append(plan.Windows, w)
			packs += len(w.Packs)
		}
	}
	if packs > f.maxPacks {
		return catalog.QueryPlan{}, querylimit.Errorf(querylimit.CatalogPlan, "too many packs")
	}
	return plan, nil
}

// Passes that compact nothing, as if every candidate failed, must try the
// candidates of a search from the start, each once, in a circle. The streams
// share a tenant, start inside a bucket, and have buckets that the plan limit
// and the input limit cut.
func TestCompactionSearchVisitsEveryCandidateInTurn(t *testing.T) {
	const window, bucket = int64(1000), int64(8000)
	ctx := context.Background()
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 141))
		origin := int64(1_000_000)
		status := catalog.Status{Contract: catalog.Contract{CoverageStart: origin, WindowMS: window}}
		cat := &searchCatalog{windows: map[string][]catalog.Window{}, maxPacks: 12 + rng.IntN(20)}
		for i := range 3 {
			source := fmt.Sprintf("s%d", i)
			start := origin + rng.Int64N(12)*window
			end := start + (8+rng.Int64N(40))*window
			for at := start; at < end; at += window {
				w := catalog.Window{Publication: catalog.Publication{Tenant: "1:0", SourceID: source, Start: at, End: at + window}}
				for p := range rng.IntN(8) {
					sum := strings.Repeat("a", 64)
					key := fmt.Sprintf("tenants/1:0/attempts/%s-%d-%d", source, at, p)
					w.Packs = append(w.Packs, catalog.PackRef{DataKey: key + ".pack", IndexKey: key + ".idx", DataSHA256: sum, IndexSHA256: sum, DataBytes: 1, IndexBytes: 1})
				}
				cat.windows["1:0/"+source] = append(cat.windows["1:0/"+source], w)
			}
			status.Coverage = append(status.Coverage, catalog.StreamCoverage{Tenant: "1:0", SourceID: source, Start: start, End: end})
		}
		search := func(c *Compactor) ([]string, []compactionCandidate, bool) {
			found, more, _, err := c.findCandidates(ctx, status, time.Now())
			if err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			var names []string
			for _, g := range found {
				names = append(names, fmt.Sprintf("%s[%d,%d)", g.sourceID, (g.start-origin)/window, (g.end-origin)/window))
			}
			return names, found, more
		}
		maxBytes := int64(20 + rng.IntN(60))
		all, allFound, _ := search(&Compactor{Catalog: cat, TargetWindow: time.Duration(bucket) * time.Millisecond, MaxSpans: 1000, MaxInputBytes: maxBytes})
		// A search without a limit visits the whole circle once.
		for i, last := range allFound {
			c := &Compactor{Catalog: cat, TargetWindow: time.Duration(bucket) * time.Millisecond, MaxSpans: 1000, MaxInputBytes: maxBytes}
			c.setResume(compactionPosition{tenant: last.tenant, sourceID: last.sourceID, ms: last.end})
			want := append(append([]string(nil), all[i+1:]...), all[:i+1]...)
			if got, _, more := search(c); fmt.Sprint(got) != fmt.Sprint(want) || more {
				t.Fatalf("seed %d behind %s: got %v more=%t, want %v", seed, all[i], got, more, want)
			}
		}
		spans := 1 + rng.IntN(4)
		c := &Compactor{Catalog: cat, TargetWindow: time.Duration(bucket) * time.Millisecond, MaxSpans: spans, MaxInputBytes: maxBytes}
		at := 0
		for pass := range 2*len(all)/spans + 2 {
			got, found, more := search(c)
			var want []string
			for i := range min(spans, len(all)) {
				want = append(want, all[(at+i)%len(all)])
			}
			if fmt.Sprint(got) != fmt.Sprint(want) || more != (len(all) > spans) {
				t.Fatalf("seed %d pass %d: got %v more=%t, want %v of %v", seed, pass, got, more, want, all)
			}
			at += len(got)
			if len(found) > 0 {
				last := found[len(found)-1]
				c.setResume(compactionPosition{tenant: last.tenant, sourceID: last.sourceID, ms: last.end})
			}
		}
	}
}
