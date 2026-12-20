package archive

import (
	"context"
	"errors"
	"testing"

	"github.com/yuuki/vmtier/internal/catalog"
)

type lostReplyCatalog struct {
	catalog.Repository
	lost      error
	reloadErr error
}

func (c *lostReplyCatalog) PublishWindow(ctx context.Context, gen uint64, pub catalog.Publication) (uint64, error) {
	next, err := c.Repository.PublishWindow(ctx, gen, pub)
	if err == nil && c.lost == nil {
		c.lost = errors.New("response lost after publication")
		return gen, c.lost
	}
	return next, err
}

func (c *lostReplyCatalog) Status(ctx context.Context) (catalog.Status, error) {
	if c.lost != nil && c.reloadErr != nil {
		return catalog.Status{}, c.reloadErr
	}
	return c.Repository.Status(ctx)
}

func TestLostPublicationReplyDoesNotFailHealthyStream(t *testing.T) {
	server, source := newSQLiteSource(t, "")
	cfg := baseConfig(server.URL)
	cfg.Tenants = []string{"7:3", "8:1"}
	a, _ := newSQLiteArchiver(t, cfg)
	repo := &lostReplyCatalog{Repository: a.Catalog}
	a.Catalog = repo
	ctx := context.Background()
	result, err := a.RunPass(ctx, testNow)
	if repo.lost == nil || !errors.Is(err, repo.lost) || errors.Is(err, catalog.ErrConflict) {
		t.Errorf("expected only the lost reply, got %v", err)
	}
	status, err := repo.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation != 2 || result.CommittedWindows != 1 {
		t.Errorf("generation %d, acknowledged windows %d, want 2 and 1", status.Generation, result.CommittedWindows)
	}
	if pending := pendingObjects(t, repo); pending != 0 {
		t.Errorf("got %d pending keys, want none", pending)
	}
	result, err = a.RunPass(ctx, testNow)
	if err != nil || result.CommittedWindows != 1 || source.exportCount("7:3") != 1 || source.exportCount("8:1") != 2 {
		t.Errorf("only the healthy tenant should advance during cooldown: %+v %v, exports %d and %d", result, err, source.exportCount("7:3"), source.exportCount("8:1"))
	}
}

func TestLostPublicationReplyReloadFailureStopsPass(t *testing.T) {
	server, source := newSQLiteSource(t, "")
	cfg := baseConfig(server.URL)
	cfg.Tenants = []string{"7:3", "8:1"}
	a, _ := newSQLiteArchiver(t, cfg)
	repo := &lostReplyCatalog{Repository: a.Catalog, reloadErr: errors.New("catalog unavailable")}
	a.Catalog = repo
	_, err := a.RunPass(context.Background(), testNow)
	if repo.lost == nil || !errors.Is(err, repo.lost) || !errors.Is(err, repo.reloadErr) {
		t.Fatalf("expected lost reply and reload failure, got %v", err)
	}
	if n := source.exportCount("8:1"); n != 0 {
		t.Fatalf("exported %d times without a fresh catalog snapshot", n)
	}
}

func TestReloadSkipsWindowPublishedByAnotherArchiver(t *testing.T) {
	server, source := newSQLiteSource(t, "")
	cfg := baseConfig(server.URL)
	cfg.Tenants = []string{"7:3", "8:1"}
	a, _ := newSQLiteArchiver(t, cfg)
	other := &Archiver{Store: a.Store, Catalog: a.Catalog, Config: cfg}
	other.Config.Tenants = []string{"8:1"}
	repo := &lostReplyCatalog{Repository: a.Catalog}
	a.Catalog = repo
	ctx := context.Background()
	a.OnWindowFailure = func(tenant, _ string, _ error) {
		if tenant == "7:3" {
			if result, err := other.RunPass(ctx, oneWindowNow); err != nil || result.CommittedWindows != 1 {
				t.Fatalf("concurrent publication: %+v %v", result, err)
			}
		}
	}
	_, err := a.RunPass(ctx, oneWindowNow)
	if repo.lost == nil || !errors.Is(err, repo.lost) || source.exportCount("8:1") != 1 {
		t.Fatalf("expected only the other archiver to export tenant 8:1, got %d exports, %v", source.exportCount("8:1"), err)
	}
}
