package agent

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
	Database      *storage.Database
	Prepare       PrepareExecution
	Model         model.ChatModel
	Logger        *slog.Logger
	Count         int
	Wake          <-chan struct{}
	ModelSecret   string
	ModelIdentity string
}

// Run waits for all execution and title workers to stop when ctx is cancelled.
func (w Workers) Run(ctx context.Context) {
	var titles sync.WaitGroup
	slots := make(chan struct{}, max(1, w.Count))
	suggestTitle := func(org, id uuid.UUID) {
		if ctx.Err() != nil {
			return
		}
		titleCtx, cancel := context.WithTimeout(ctx, titleTimeout)
		input, err := w.Database.PrepareChatTitle(titleCtx, org, id)
		if err != nil || input == "" || w.Model == nil {
			cancel()
			return
		}
		select {
		case slots <- struct{}{}:
			titles.Go(func() {
				defer cancel()
				defer func() { <-slots }()
				w.generateChatTitle(titleCtx, org, id, input)
			})
		default:
			// The first-question excerpt is already durable.
			cancel()
		}
	}
	var running sync.WaitGroup
	for range max(1, w.Count) {
		running.Go(func() {
			runExecutionWorker(ctx, w.Database, w.Wake, w.Prepare, w.Logger, suggestTitle, w.ModelSecret, w.ModelIdentity)
		})
	}
	running.Wait()
	titles.Wait()
}
