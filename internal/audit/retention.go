package audit

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

const (
	MaxRetentionDays   = 365
	pruneBatch         = 1000
	maxBatchesPerSweep = 50
)

type Retention struct {
	Organization uuid.UUID
	Days         int
}

type Retentions interface {
	DeclaredRetentions(ctx context.Context) ([]Retention, error)
	PruneEventsBefore(ctx context.Context, organization uuid.UUID,
		before time.Time, limit int) (int64, error)
}

type Pruner struct {
	Retentions Retentions
	Logger     *slog.Logger
}

func (p Pruner) Sweep(ctx context.Context, now time.Time) error {
	declared, err := p.Retentions.DeclaredRetentions(ctx)
	if err != nil {
		p.Logger.ErrorContext(ctx, "the declared audit retention schedules could not be read",
			slog.String("error", err.Error()))
		return errors.New("could not read audit retention schedules")
	}

	var failed bool
	for _, retention := range declared {
		removed, pruneErr := p.prune(ctx, retention, now)
		if pruneErr != nil {
			failed = true
			p.Logger.ErrorContext(ctx, "a tenant's audit retention schedule could not be applied",
				slog.String("organization", retention.Organization.String()),
				slog.Int("retention_days", retention.Days),
				slog.String("error", pruneErr.Error()))
			continue
		}
		if removed == 0 {
			continue
		}
		p.Logger.InfoContext(ctx, "audit events removed by the tenant's retention schedule",
			slog.String("organization", retention.Organization.String()),
			slog.Int("retention_days", retention.Days),
			slog.Int64("removed", removed))
	}
	if failed {
		return errors.New("could not apply every audit retention schedule")
	}
	return nil
}

func (p Pruner) prune(ctx context.Context, retention Retention, now time.Time) (int64, error) {
	horizon := now.AddDate(0, 0, -retention.Days).UTC()

	var removed int64
	for range maxBatchesPerSweep {
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		batch, err := p.Retentions.PruneEventsBefore(
			ctx, retention.Organization, horizon, pruneBatch)
		removed += batch
		if err != nil {
			return removed, err
		}
		if batch < pruneBatch {
			return removed, nil
		}
	}
	p.Logger.InfoContext(ctx, "a tenant's audit backlog outlasted this sweep and continues next",
		slog.String("organization", retention.Organization.String()),
		slog.Int64("removed", removed))
	return removed, nil
}
