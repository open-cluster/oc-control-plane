package jobs

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/riverqueue/river"

	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

type sessionCleanup struct{}
type auditRetention struct{}
type changeRetention struct{}
type postmortemReconciliation struct{}

func (sessionCleanup) Kind() string  { return "session_cleanup" }
func (auditRetention) Kind() string  { return "audit_retention" }
func (changeRetention) Kind() string { return "change_retention" }

func (postmortemReconciliation) Kind() string {
	// Keep the persisted kind so existing jobs still run after an upgrade.
	return "postmortem_input_retention"
}

func sessionCleanupWorker(db *storage.Database, logger *slog.Logger) river.Worker[sessionCleanup] {
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[sessionCleanup]) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if _, err := db.PruneSessions(ctx); err != nil {
			logger.ErrorContext(ctx, "session cleanup failed", slog.String("error", err.Error()))
			return errors.New("could not prune sessions")
		}
		return nil
	})
}

func postmortemReconciliationWorker(db *storage.Database) river.Worker[postmortemReconciliation] {
	return river.WorkFunc(func(ctx context.Context, _ *river.Job[postmortemReconciliation]) error {
		if err := db.ReconcileAbandonedPostmortemGenerations(ctx); err != nil {
			return errors.New("could not reconcile abandoned Postmortem generations")
		}
		return nil
	})
}
