package ai

import (
	"context"
	"log/slog"
	"sync"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

// Workers runs durable executions and their best-effort Chat titles.
type Workers struct {
	Database    *storage.Database
	Prepare     PrepareExecution
	Model       model.ChatModel
	Logger      *slog.Logger
	Count       int
	Wake        <-chan struct{}
	SlackWake   <-chan struct{}
	ModelSecret string
}

// Run waits for all execution and title workers to stop when ctx is cancelled.
func (w Workers) Run(ctx context.Context) {
	var titles sync.WaitGroup
	slots := make(chan struct{}, max(1, w.Count))
	suggestTitle := func(org, id uuid.UUID, fallback string) {
		if w.Model == nil || ctx.Err() != nil {
			return
		}
		select {
		case slots <- struct{}{}:
			titles.Go(func() {
				defer func() { <-slots }()
				w.generateChatTitle(ctx, org, id, fallback)
			})
		default:
			// The first-question excerpt is already durable.
		}
	}
	var running sync.WaitGroup
	for range max(1, w.Count) {
		running.Go(func() {
			runExecutionWorker(ctx, w.Database, w.Wake, w.SlackWake, w.Prepare, w.Logger, suggestTitle, w.ModelSecret)
		})
	}
	running.Wait()
	titles.Wait()
}
