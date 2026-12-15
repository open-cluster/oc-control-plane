package app

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/open-cluster/oc-control-plane/internal/agent"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
)

func startWorkers(ctx context.Context, group *errgroup.Group, process assembled) {
	if process.prepareExecution != nil {
		workers := agent.Workers{
			Database:    process.database,
			Prepare:     process.prepareExecution,
			Logger:      process.logger,
			Count:       process.config.ExecutionWorkers,
			Wake:        process.executionWake,
			ModelSecret: process.config.ModelAPIKey,
			Live:        process.live,
		}
		group.Go(func() error {
			workers.Run(ctx)
			return nil
		})
	}
	startSlackReplyWorker(ctx, group, process)
}

func startSlackReplyWorker(
	ctx context.Context,
	group *errgroup.Group,
	process assembled,
) {
	worker := slack.Worker{
		Replies:  process.database,
		Live:     process.live,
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
