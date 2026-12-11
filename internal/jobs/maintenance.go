package jobs

import (
	"context"
	"errors"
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

type sessionCleanup struct{}
type auditRetention struct{}
type changeRetention struct{}
type postmortemInputRetention struct{}

func (sessionCleanup) Kind() string  { return "session_cleanup" }
func (auditRetention) Kind() string  { return "audit_retention" }
func (changeRetention) Kind() string { return "change_retention" }

func (postmortemInputRetention) Kind() string { return "postmortem_input_retention" }

func Start(ctx context.Context, db *storage.Database, logger *slog.Logger, changeRetentionDays int,
	chatModel model.ChatModel, modelSecret string,
) (func(context.Context) error, error) {
	workers := river.NewWorkers()
	river.AddWorker(workers, chatTitleWorker(db, chatModel, modelSecret))
	river.AddWorker(workers, postmortemGenerationWorker(db, chatModel, modelSecret))
	auditPruner := audit.Pruner{Retentions: db, Logger: logger}
	changePruner := changes.Pruner{Retention: db, Logger: logger, Days: changeRetentionDays}

	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[sessionCleanup]) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if _, err := db.PruneSessions(ctx); err != nil {
			logger.ErrorContext(ctx, "session cleanup failed", slog.String("error", err.Error()))
			return errors.New("could not prune sessions")
		}
		return nil
	}))
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[auditRetention]) error {
		return auditPruner.Sweep(ctx)
	}))
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[changeRetention]) error {
		return changePruner.Sweep(ctx)
	}))

	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[postmortemInputRetention]) error {
		if err := db.PruneAbandonedPostmortemInput(ctx); err != nil {
			return errors.New("could not prune abandoned Postmortem input")
		}
		return nil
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
			sweepEvery(postmortemInputRetention{}, time.Hour),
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
