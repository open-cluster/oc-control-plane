package migration

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

//go:embed migrations/*.sql
var files embed.FS

const baseline = "migrations/0001_initial.sql"

// Apply runs the pending migrations and records them in one transaction.
// Deployments run one Apply at a time per database.
func Apply(ctx context.Context, dsn string) ([]string, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("database has an unusable connection string")
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, databaseError("connecting to the database", err)
	}
	defer pool.Close()

	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, databaseError("starting the migration transaction", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	applied, err := prepareLedger(ctx, tx)
	if err != nil {
		return nil, err
	}
	pending, err := pendingMigrations(applied)
	if err != nil {
		return nil, err
	}
	var installed []string
	for _, file := range pending {
		version := migrationVersion(file)
		statements, err := files.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(statements)); err != nil {
			return nil, databaseError("applying "+version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO public.schema_migration (version) VALUES ($1)`, version); err != nil {
			return nil, databaseError("recording "+version, err)
		}
		installed = append(installed, version)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, databaseError("committing migrations", err)
	}
	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		return installed, databaseError("initializing River migrations", err)
	}
	// Later River migrations use enum values committed by earlier migrations.
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return installed, databaseError("applying River migrations", err)
	}
	return installed, nil
}

// Check verifies the complete migration history using a read-only transaction.
func Check(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return databaseError("starting the schema check", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	applied, err := ledgerVersions(ctx, tx)
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) && postgresError.Code == "42P01" {
		return errors.New("the migration ledger is missing; run the migration command")
	}
	if err != nil {
		return databaseError("reading the migration ledger", err)
	}
	pending, err := pendingMigrations(applied)
	if err != nil {
		return err
	}
	if len(pending) != 0 {
		return fmt.Errorf("schema migration %s is pending; run the migration command", migrationVersion(pending[0]))
	}
	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		return databaseError("initializing River schema check", err)
	}
	result, err := migrator.ValidateTx(ctx, tx, nil)
	if err != nil {
		return databaseError("checking River migrations", err)
	}
	if !result.OK {
		return errors.New("incompatible River schema; run the migration command")
	}
	return nil
}

func prepareLedger(ctx context.Context, tx pgx.Tx) ([]string, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT pg_catalog.to_regclass('public.schema_migration') IS NOT NULL`).Scan(&exists); err != nil {
		return nil, databaseError("inspecting the migration ledger", err)
	}
	if exists {
		applied, err := ledgerVersions(ctx, tx)
		if err != nil {
			return nil, databaseError("reading the migration ledger", err)
		}
		if len(applied) != 0 {
			return applied, nil
		}
	}

	var objects bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM pg_catalog.pg_class object
			JOIN pg_catalog.pg_namespace namespace ON namespace.oid = object.relnamespace
			WHERE namespace.nspname = 'public'
			  AND object.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
			  AND ($1 = false OR object.relname <> 'schema_migration')
		) OR EXISTS (
			SELECT 1
			FROM pg_catalog.pg_proc object
			JOIN pg_catalog.pg_namespace namespace ON namespace.oid = object.pronamespace
			WHERE namespace.nspname = 'public'
		)`, exists).Scan(&objects); err != nil {
		return nil, databaseError("inspecting the application schema", err)
	}
	if objects {
		return nil, errors.New("unledgered application objects found; use a database with a supported migration history")
	}
	if !exists {
		if _, err := tx.Exec(ctx, `
			CREATE TABLE public.schema_migration (
				version    text        PRIMARY KEY,
				applied_at timestamptz NOT NULL DEFAULT now()
			)`); err != nil {
			return nil, databaseError("creating the migration ledger", err)
		}
	}
	return nil, nil
}

func ledgerVersions(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT version FROM public.schema_migration`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// pendingMigrations refuses unknown or incomplete histories before making schema changes.
func pendingMigrations(applied []string) ([]string, error) {
	migrations, err := fs.Glob(files, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	if len(migrations) == 0 || migrations[0] != baseline {
		return nil, errors.New("the initial schema migration is missing")
	}

	present := make(map[string]struct{}, len(applied))
	for _, version := range applied {
		present[version] = struct{}{}
	}
	if len(present) != len(applied) {
		return nil, errors.New("duplicate versions in the migration ledger")
	}

	var pending []string
	for _, file := range migrations {
		version := migrationVersion(file)
		if _, done := present[version]; done {
			if len(pending) != 0 {
				return nil, fmt.Errorf("out-of-order migration history: %s is recorded after missing %s",
					version, migrationVersion(pending[0]))
			}
			delete(present, version)
		} else {
			pending = append(pending, file)
		}
	}
	if len(present) != 0 {
		return nil, errors.New("unrecognized version in the migration ledger; pre-release schemas are not supported for in-place upgrade")
	}
	return pending, nil
}

func migrationVersion(file string) string {
	return strings.TrimSuffix(path.Base(file), ".sql")
}

func databaseError(operation string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", operation, err)
	}
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		return fmt.Errorf("%s failed (SQLSTATE %s)", operation, postgresError.Code)
	}
	return fmt.Errorf("%s failed", operation)
}
