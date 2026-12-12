package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func Start(ctx context.Context, db *storage.Database, logger *slog.Logger, changeRetentionDays int,
	chatModel model.ChatModel, modelSecret string,
) (func(context.Context) error, error) {
	workers := river.NewWorkers()
	river.AddWorker(workers, chatTitleWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, postmortemGenerationWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, sessionCleanupWorker(db, logger))
	river.AddWorker(workers, auditRetentionWorker(db, logger))
	river.AddWorker(workers, changeRetentionWorker(db, logger, changeRetentionDays))
	river.AddWorker(workers, postmortemCleanupWorker(db))

	return db.StartRiver(ctx, &river.Config{
		Logger:      logger,
		MaxAttempts: 3,
		Workers:     workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault:                {MaxWorkers: 3},
			storage.ChatTitleQueue:            {MaxWorkers: 2},
			storage.PostmortemGenerationQueue: {MaxWorkers: 1},
		},
		PeriodicJobs: []*river.PeriodicJob{
			sweepEvery(sessionCleanup{}, time.Minute),
			sweepEvery(auditRetention{}, time.Hour),
			sweepEvery(changeRetention{}, time.Hour),
			sweepEvery(postmortemCleanup{}, time.Hour),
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
