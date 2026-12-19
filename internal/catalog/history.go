package catalog

import (
	"context"
	"errors"
)

// An auxiliary table exists only while bootstrapping. Ordinary opens (including
// backup and migration) fail closed even between generation invocations.
func (s *SQLite) historyActive(ctx context.Context) (bool, error) {
	var active bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_import')").Scan(&active)
	return active, err
}

// OpenHistory holds the same exclusive directory lock as OpenSQLite.
func OpenHistory(ctx context.Context, dir, id string) (*SQLite, error) {
	return openCheckedSQLite(ctx, dir, id, true)
}

// BindHistory pins a plan before object I/O. Only a fresh catalog can begin.
func (s *SQLite) BindHistory(ctx context.Context, digest string) error {
	active, err := s.historyActive(ctx)
	if err != nil {
		return err
	}
	if active {
		var stored string
		if err = s.db.QueryRowContext(ctx, "SELECT digest FROM history_import").Scan(&stored); err != nil {
			return err
		}
		if stored != digest {
			return errors.New("history plan differs from original")
		}
		return nil
	}
	state, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if err := freshHistory(state); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "CREATE TABLE history_import (digest TEXT NOT NULL)"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO history_import VALUES (?)", digest); err != nil {
		return err
	}
	return tx.Commit()
}

// FinishHistory releases the guard only after all streams reached the handoff.
func (s *SQLite) FinishHistory(ctx context.Context, end int64) error {
	state, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if err := completeHistory(state, end); err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, "DROP TABLE history_import")
	return err
}

func freshHistory(state Status) error {
	if state.Generation != 0 {
		return errors.New("import-history requires a new catalog")
	}
	for _, st := range state.Coverage {
		if st.Start != state.Contract.CoverageStart || st.End != st.Start {
			return errors.New("history requires all streams at the catalog origin")
		}
	}
	return nil
}

func completeHistory(state Status, end int64) error {
	for _, st := range state.Coverage {
		if st.End != end {
			return errors.New("incomplete history coverage")
		}
	}
	return nil
}
