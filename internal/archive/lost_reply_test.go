package archive

import (
	"context"
	"errors"
	"testing"

	"github.com/yuuki/vmtier/internal/catalog"
)

// lostFirstReply commits the first publication and loses its reply.
type lostFirstReply struct {
	catalog.Repository
	lost bool
}

func (c *lostFirstReply) PublishWindow(ctx context.Context, expected uint64, p catalog.Publication) (uint64, error) {
	next, err := c.Repository.PublishWindow(ctx, expected, p)
	if err == nil && !c.lost {
		c.lost = true
		return 0, errors.New("response lost after publication")
	}
	return next, err
}

// After a publication whose reply is lost, the pass keeps the generation it
// read before that publication and uses it for the next stream. The catalog
// refuses that stream with ErrConflict after its whole export, upload and
// read back, and the stream gets a retry delay although nothing is wrong
// with it (AGENTS.md: "after an ambiguous commit, reload coverage first";
// RunPass: "healthy streams can continue").
func TestLostPublicationReplyDoesNotFailHealthyStream(t *testing.T) {
	server, source := newSQLiteSource(t, "")
	cfg := baseConfig(server.URL)
	cfg.Tenants = []string{"7:3", "8:1"}
	a, _ := newSQLiteArchiver(t, cfg)
	repo := a.Catalog
	a.Catalog = &lostFirstReply{Repository: repo}
	ctx := context.Background()
	result, err := a.RunPass(ctx, testNow)
	if err == nil {
		t.Fatalf("the lost reply was not reported: %+v", result)
	}
	if errors.Is(err, catalog.ErrConflict) {
		t.Errorf("the healthy stream failed with a generation conflict after the lost reply: %v", err)
	}
	status, serr := repo.Status(ctx)
	if serr != nil {
		t.Fatal(serr)
	}
	if status.Generation != 2 || result.CommittedWindows != 1 {
		t.Errorf("generation %d, acknowledged windows %d; want both first windows committed and one acknowledged", status.Generation, result.CommittedWindows)
	}
	if n := pendingObjects(t, repo); n != 0 {
		t.Errorf("%d pending keys of an attempt that the stale generation wasted", n)
	}
	// The healthy stream must not wait for the retry delay.
	if _, err := a.RunPass(ctx, testNow); err != nil {
		t.Fatal(err)
	}
	if got := source.exportCount("8:1"); got != 2 {
		t.Errorf("tenant 8:1 was exported %d times after two passes, want 2", got)
	}
}
