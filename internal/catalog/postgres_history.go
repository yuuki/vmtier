package catalog

import (
	"context"
	"database/sql"
	"errors"
)

// OpenPostgresHistory opens the offline command's handle. It can acquire
// the regular lease between generations while ordinary clients are excluded.
func OpenPostgresHistory(ctx context.Context, dsn, id string) (*Postgres, error) {
	p, err := connectPostgres(ctx, dsn, id)
	if err != nil {
		return nil, err
	}
	p.history = true
	return p, nil
}

// Use the transaction's snapshot, including for a reader whose snapshot
// predates completion. Writers check after locking catalog_state.
func (p *Postgres) historyActive(ctx context.Context, tx *sql.Tx) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='vmtier_history_import')`, p.schemaName).Scan(&active)
	return active, err
}

// BindHistory pins the plan under the state lock. An online stream addition
// between the CLI's initial check and this transaction must not be missed.
func (p *Postgres) BindHistory(ctx context.Context, lease Lease, digest string, contract Contract) error {
	return p.historyChange(ctx, lease, func(tx *sql.Tx, state Status, active bool) error {
		if !EqualContract(state.Contract, contract) {
			return errors.New("history requires the exact catalog contract")
		}
		if active {
			var stored string
			if err := tx.QueryRowContext(ctx, "SELECT digest FROM "+p.table("vmtier_history_import")).Scan(&stored); err != nil {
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
		if _, err := tx.ExecContext(ctx, "CREATE TABLE "+p.table("vmtier_history_import")+" (digest TEXT NOT NULL)"); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO "+p.table("vmtier_history_import")+" VALUES ($1)", digest)
		return err
	})
}

func (p *Postgres) FinishHistory(ctx context.Context, lease Lease, end int64) error {
	return p.historyChange(ctx, lease, func(tx *sql.Tx, state Status, active bool) error {
		if !active {
			return errors.New("missing history plan")
		}
		if err := completeHistory(state, end); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "DROP TABLE "+p.table("vmtier_history_import"))
		return err
	})
}

func (p *Postgres) historyChange(ctx context.Context, lease Lease, change func(*sql.Tx, Status, bool) error) error {
	if !p.history {
		return errors.New("history command handle required")
	}
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := p.readStatus(ctx, tx, true)
	if err != nil {
		return err
	}
	active, err := p.historyActive(ctx, tx)
	if err != nil {
		return err
	}
	if err = change(tx, state, active); err != nil {
		return err
	}
	if err = p.validateLease(ctx, tx, lease); err != nil {
		return err
	}
	return tx.Commit()
}
