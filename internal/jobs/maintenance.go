package jobs

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/riverqueue/river"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/changes"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

type attachmentCleanup struct{}

func (attachmentCleanup) Kind() string { return "attachment_cleanup" }

type sessionCleanup struct{}
type auditRetention struct{}
type changeRetention struct{}
type postmortemCleanup struct{}

func (sessionCleanup) Kind() string  { return "session_cleanup" }
func (auditRetention) Kind() string  { return "audit_retention" }
func (changeRetention) Kind() string { return "change_retention" }

func (postmortemCleanup) Kind() string {
	// Keep the persisted kind so existing jobs still run after an upgrade.
	return "postmortem_input_retention"
}

func attachmentCleanupWorker(db *storage.Database) river.Worker[attachmentCleanup] {
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[attachmentCleanup]) error {
		if err := db.CleanupAttachments(ctx); err != nil {
			return errors.New("attachment cleanup failed")
		}
		return nil
	})
}

func sessionCleanupWorker(db *storage.Database, logger *slog.Logger) river.Worker[sessionCleanup] {
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[sessionCleanup]) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		for {
			n, err := db.PruneSessions(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "session cleanup failed", slog.String("error", err.Error()))
				return errors.New("could not prune sessions")
			}
			if n == 0 {
				return nil
			}
		}
	})
}

func auditRetentionWorker(db *storage.Database, logger *slog.Logger) river.Worker[auditRetention] {
	pruner := audit.Pruner{Retentions: db, Logger: logger}
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[auditRetention]) error {
		return pruner.Sweep(ctx, time.Now())
	})
}

func changeRetentionWorker(db *storage.Database, logger *slog.Logger) river.Worker[changeRetention] {
	pruner := changes.Pruner{Retention: db, Logger: logger}
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[changeRetention]) error {
		return pruner.Sweep(ctx, time.Now())
	})
}

func postmortemCleanupWorker(db *storage.Database) river.Worker[postmortemCleanup] {
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[postmortemCleanup]) error {
		if err := db.FailAbandonedPostmortemGenerations(ctx); err != nil {
			return errors.New("could not clean up abandoned Postmortem generations")
		}
		return nil
	})
}
