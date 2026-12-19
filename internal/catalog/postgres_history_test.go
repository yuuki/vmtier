package catalog

import (
	"errors"
	"testing"
	"time"
)

func TestPostgresHistoryGuardAndTakeover(t *testing.T) {
	c := contract()
	ctx, dsn, db, ordinary := postgresTestStore(t, c)
	pg, err := OpenPostgresHistory(ctx, dsn, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	a, err := pg.AcquireLease(ctx, "first", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = pg.BindHistory(ctx, a, "plan", c); err != nil {
		t.Fatal(err)
	}
	var version int
	if err = db.QueryRowContext(ctx, "SELECT schema_version FROM "+pg.table("catalog_state")).Scan(&version); err != nil || version != -PostgreSQLSchemaVersion {
		t.Fatalf("legacy guard version=%d: %v", version, err)
	}
	if _, err = ordinary.Status(ctx); err == nil {
		t.Fatal("already open gateway read unfinished history")
	}
	if err = pg.ReleaseLease(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err = ordinary.AcquireLease(ctx, "live", time.Minute); err == nil {
		t.Fatal("live scheduler acquired lease between generations")
	}
	b, err := pg.AcquireLease(ctx, "next", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = pg.BindHistory(ctx, b, "changed", c); err == nil {
		t.Fatal("accepted changed plan")
	}
	if err = pg.BindHistory(ctx, b, "plan", c); err != nil {
		t.Fatal(err)
	}
	if err = pg.FinishHistory(ctx, b, 200); err == nil {
		t.Fatal("finished without coverage")
	}
	w := Publication{Tenant: "1:2", SourceID: "a", Start: 100, End: 200}
	if _, err = pg.Fenced(a).PublishWindow(ctx, 0, w); !errors.Is(err, ErrLeaseLost) {
		t.Fatal(err)
	}
	if _, err = pg.Fenced(b).PublishWindow(ctx, 0, w); err != nil {
		t.Fatal(err)
	}
	if err = pg.FinishHistory(ctx, a, 200); !errors.Is(err, ErrLeaseLost) {
		t.Fatal(err)
	}
	if _, err = ordinary.Status(ctx); err == nil {
		t.Fatal("stale lease removed guard")
	}
	if err = pg.FinishHistory(ctx, b, 200); err != nil {
		t.Fatal(err)
	}
	if state := postgresStatus(t, ctx, ordinary); state.Generation != 1 {
		t.Fatal(state)
	}
	if err = pg.BindHistory(ctx, b, "plan", c); err == nil {
		t.Fatal("reopened completed import")
	}
}
