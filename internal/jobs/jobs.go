package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/changes"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

// Preserve the deployed per-replica title capacity independently of agent execution.
const chatTitleWorkers = 8

func Start(ctx context.Context, db *storage.Database, logger *slog.Logger, changeRetentionDays int,
	chatModel model.ChatModel, modelSecret string,
) (func(context.Context) error, error) {
	workers := river.NewWorkers()
	river.AddWorker(workers, chatTitleWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, postmortemGenerationWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, sessionCleanupWorker(db, logger))
	river.AddWorker(workers, postmortemReconciliationWorker(db))

	auditPruner := audit.Pruner{Retentions: db, Logger: logger}
	changePruner := changes.Pruner{Retention: db, Logger: logger, Days: changeRetentionDays}
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[auditRetention]) error {
		return auditPruner.Sweep(ctx)
	}))
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[changeRetention]) error {
		return changePruner.Sweep(ctx)
	}))

	return db.StartRiver(ctx, &river.Config{
		Logger:      logger,
		MaxAttempts: 3,
		Workers:     workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault:                {MaxWorkers: 3},
			storage.ChatTitleQueue:            {MaxWorkers: chatTitleWorkers},
			storage.PostmortemGenerationQueue: {MaxWorkers: 1},
		},
		PeriodicJobs: []*river.PeriodicJob{
			sweepEvery(sessionCleanup{}, time.Minute),
			sweepEvery(auditRetention{}, time.Hour),
			sweepEvery(changeRetention{}, time.Hour),
			sweepEvery(postmortemReconciliation{}, time.Hour),
		},
	})
}

func sweepEvery(args river.JobArgs, interval time.Duration) *river.PeriodicJob {
	return river.NewPeriodicJob(river.PeriodicInterval(interval), func() (river.JobArgs, *river.InsertOpts) {
		return args, &river.InsertOpts{UniqueOpts: river.UniqueOpts{
			ByQueue: true,
			ByState: []rivertype.JobState{
				rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning,
				rivertype.JobStateRetryable, rivertype.JobStateScheduled,
			},
		}}
	}, &river.PeriodicJobOpts{ID: args.Kind(), RunOnStart: true})
}
