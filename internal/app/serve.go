package app

import (
	"context"
	"log/slog"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/open-cluster/oc-control-plane/internal/server"
)

func serve(ctx context.Context, process assembled) error {
	cfg, logger := process.config, process.logger
	process.streamContext = ctx

	handler, err := httpRoutes(process)
	if err != nil {
		return err
	}
	httpServer, err := server.Start(ctx, cfg.HTTPListenAddress, handler)
	if err != nil {
		return err
	}
	defer func() { _ = httpServer.Close() }()
	logger.Info("HTTP listener started", slog.String("address", httpServer.Addr().String()))

	failed := make(chan error, 1)
	relays, err := startRelayEndpoint(process, failed)
	if err != nil {
		return err
	}
	defer relays.stop(defaultShutdownTimeout, logger)

	if process.onListen != nil {
		process.onListen(httpServer.Addr())
	}

	workerCtx, stopWorkers := context.WithCancel(ctx)
	workers, workerCtx := errgroup.WithContext(workerCtx)
	startWorkers(workerCtx, workers, process)
	defer func() {
		stopWorkers()
		_ = workers.Wait()
	}()

	select {
	case serveErr := <-httpServer.Done():
		return serveErr
	case serveErr := <-failed:
		return serveErr
	case <-ctx.Done():
	}

	logger.Info("Listeners draining", slog.Int64("timeout_ms", defaultShutdownTimeout.Milliseconds()))
	drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultShutdownTimeout)
	defer cancel()

	var stopped sync.WaitGroup
	stopped.Go(func() {
		relays.stop(defaultShutdownTimeout, logger)
	})

	err = httpServer.Shutdown(drainCtx)
	stopped.Wait()
	if err != nil {
		return err
	}
	logger.Info("HTTP listener drained")
	return nil
}
