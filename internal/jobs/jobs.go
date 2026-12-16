package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
	"github.com/open-cluster/oc-control-plane/internal/store/s3"
)

func Start(ctx context.Context, db *storage.Database, logger *slog.Logger,
	chatModel model.ChatModel, modelSecret string, objects *s3.Store,
) (func(context.Context) error, error) {
	workers := river.NewWorkers()
	river.AddWorker(workers, chatTitleWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, postmortemGenerationWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, sessionCleanupWorker(db, logger))
	river.AddWorker(workers, auditRetentionWorker(db, logger))
	river.AddWorker(workers, changeRetentionWorker(db, logger))
	river.AddWorker(workers, postmortemCleanupWorker(db))
	river.AddWorker(workers, attachmentCleanupWorker(db, objects))

	cfg := &river.Config{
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
	}
	if objects != nil {
		cfg.PeriodicJobs = append(cfg.PeriodicJobs, sweepEvery(attachmentCleanup{}, time.Minute))
	}
	return db.StartRiver(ctx, cfg)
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
