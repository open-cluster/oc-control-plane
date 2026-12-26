package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/exaring/otelpgx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"go.opentelemetry.io/otel/attribute"

	"github.com/open-cluster/oc-control-plane/internal/migration"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
	"github.com/open-cluster/oc-control-plane/internal/store/s3"
)

var ErrUnknownOrganization = errors.New("organization names no tenant")

type Database struct {
	AttachmentStore *s3.Store
	pool            *pgxpool.Pool
	queries         *dbgen.Queries
	river           *river.Client[pgx.Tx]
}

func OpenDatabase(ctx context.Context, dsn string) (*Database, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("storage: database connection string is required")
	}
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The parser error may contain a password from the DSN.
		return nil, errors.New("storage: database has an unusable connection string")
	}
	poolConfig.ConnConfig.Tracer = otelpgx.NewTracer(
		otelpgx.WithTrimSQLInSpanName(),
		otelpgx.WithDisableQuerySpanNamePrefix(),
	)
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, errors.New("storage: database could not be opened")
	}
	return &Database{pool: pool, queries: dbgen.New(pool)}, nil
}

func (p *Database) RecordPoolStats() error {
	return otelpgx.RecordStats(p.pool, otelpgx.WithStatsAttributes(attribute.String("db.client.connection.pool.name", "control-plane")))
}

func requireOrganizationID(organization uuid.UUID) error {
	if organization == uuid.Nil {
		return fmt.Errorf("%w: the empty organization names no tenant", ErrUnknownOrganization)
	}
	return nil
}

func (d *Database) Ping(ctx context.Context) error {
	if err := d.pool.Ping(ctx); err != nil {
		return fmt.Errorf("database is unreachable: %w", err)
	}
	return nil
}

func (d *Database) Close() {
	if d != nil && d.pool != nil {
		d.pool.Close()
	}
}

func (d *Database) CheckSchema(ctx context.Context) error {
	return migration.Check(ctx, d.pool)
}

func (d *Database) StartRiver(ctx context.Context, config *river.Config) (func(context.Context) error, error) {
	client, err := river.NewClient(riverpgxv5.New(d.pool), config)
	if err != nil {
		return nil, err
	}
	if err := client.Start(ctx); err != nil {
		return nil, err
	}
	d.river = client
	return client.Stop, nil
}
