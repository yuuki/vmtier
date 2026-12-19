package catalog

import (
	"context"
	"errors"
)

// OpenHistory holds the same exclusive directory lock as OpenSQLite.
func OpenHistory(ctx context.Context, dir, id string) (*SQLite, error) {
	return openCheckedSQLite(ctx, dir, id, true)
}

// BindHistory pins a plan before object I/O. Only a fresh catalog can begin.
func (s *SQLite) BindHistory(ctx context.Context, digest string) error {
	if !s.history {
		return errors.New("history command handle required")
	}
	state, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if state.SchemaVersion < 0 {
		var stored string
		if err = s.db.QueryRowContext(ctx, "SELECT digest FROM history_import").Scan(&stored); err != nil {
			return err
		}
		if stored != digest {
			return errors.New("history plan differs from original")
		}
		return nil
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
	if _, err = tx.ExecContext(ctx, "UPDATE catalog_state SET schema_version=-schema_version WHERE singleton=1"); err != nil {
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
	if state.SchemaVersion >= 0 {
		return errors.New("missing history plan")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "DROP TABLE history_import"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE catalog_state SET schema_version=-schema_version WHERE singleton=1"); err != nil {
		return err
	}
	return tx.Commit()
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

// An unfinished import uses the negative of its schema version so even older
// binaries refuse to open it. Only the importer can read that exact version.
// The sign and the plan table change atomically under the catalog lock.
func checkHistoryVersion(stored, version int, importing bool) error {
	if stored == version {
		return nil
	}
	if stored == -version && version > 0 {
		if importing {
			return nil
		}
		return errors.New("unfinished import-history: resume with the original plan")
	}
	return schemaVersionError(stored, version)
}
