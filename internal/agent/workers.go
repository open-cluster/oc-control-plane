package agent

import (
	"context"
	"log/slog"
	"sync"

	"github.com/open-cluster/oc-control-plane/internal/execution"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

// Workers runs durable agent executions.
type Workers struct {
	Database    *storage.Database
	Prepare     PrepareExecution
	Logger      *slog.Logger
	Count       int
	Wake        <-chan struct{}
	ModelSecret string
	Live        *execution.Live
}

// Run waits for all execution workers to stop when ctx is cancelled.
func (w Workers) Run(ctx context.Context) {
	var running sync.WaitGroup
	for range max(1, w.Count) {
		running.Go(func() {
			runExecutionWorker(ctx, w.Database, w.Wake, w.Prepare, w.Logger, w.ModelSecret, w.Live)
		})
	}
	running.Wait()
}
