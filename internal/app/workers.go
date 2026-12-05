package app

import (
	"context"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/open-cluster/oc-control-plane/internal/agent"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/changes"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
)

const auditPruneInterval = time.Hour

func startWorkers(ctx context.Context, group *errgroup.Group, process assembled) {
	if process.prepareExecution != nil {
		var modelIdentity string
		if process.config.ModelProvider != "" {
			modelIdentity = process.config.ModelProvider + "/" + process.config.ModelName
		}
		workers := agent.Workers{
			Database:      process.database,
			Prepare:       process.prepareExecution,
			Model:         process.chatModel,
			Logger:        process.logger,
			Count:         process.config.ExecutionWorkers,
			Wake:          process.executionWake,
			ModelSecret:   process.config.ModelAPIKey,
			ModelIdentity: modelIdentity,
		}
		group.Go(func() error {
			workers.Run(ctx)
			return nil
		})
	}
	startAuditPruner(ctx, group, process)
	startSessionPruner(ctx, group, process)
	startChangesPruner(ctx, group, process)
	startSlackReplyWorker(ctx, group, process)
}

func startAuditPruner(ctx context.Context, group *errgroup.Group, process assembled) {
	pruner := audit.Pruner{
		Retentions: process.database,
		Logger:     process.logger,
		Interval:   auditPruneInterval,
	}

	group.Go(func() error {
		pruner.Run(ctx)
		return nil
	})
	process.logger.Info("audit retention pruner started",
		slog.Duration("interval", auditPruneInterval))
}

func startChangesPruner(ctx context.Context, group *errgroup.Group, process assembled) {
	pruner := changes.Pruner{
		Retention: process.database,
		Logger:    process.logger,
		Days:      defaultChangeRetentionDays,
		Interval:  auditPruneInterval,
	}

	group.Go(func() error {
		pruner.Run(ctx)
		return nil
	})
	process.logger.Info("change retention pruner started",
		slog.Int("retention_days", defaultChangeRetentionDays))
}

func startSlackReplyWorker(
	ctx context.Context,
	group *errgroup.Group,
	process assembled,
) {
	worker := slack.Worker{
		Replies:  process.database,
		Client:   process.slackClient,
		Sealer:   process.sealer,
		Logger:   process.logger,
		Counters: slack.NewInstruments(process.logger),
	}

	group.Go(func() error {
		worker.Run(ctx)
		return nil
	})

	process.logger.Info("slack delivery worker started")
}
