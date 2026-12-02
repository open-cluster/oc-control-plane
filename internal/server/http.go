// Package server owns the HTTP listener and its lifecycle.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

// HTTP serves an assembled handler without owning its application dependencies.
type HTTP struct {
	server   *http.Server
	listener net.Listener
	done     chan error
}

// Start binds the address and begins serving the handler.
func Start(ctx context.Context, address string, handler http.Handler) (*HTTP, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listening on %s: %w", address, err)
	}
	endpoint := &HTTP{
		server: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
			// Process cancellation starts draining; in-flight requests keep their context.
			BaseContext: func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
		},
		listener: listener,
		done:     make(chan error, 1),
	}
	go func() {
		err := endpoint.server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		endpoint.done <- err
		close(endpoint.done)
	}()
	return endpoint, nil
}

func (s *HTTP) Addr() net.Addr { return s.listener.Addr() }

// Done reports the Serve result after the listener stops accepting connections.
func (s *HTTP) Done() <-chan error { return s.done }

// Shutdown stops accepting requests and lets active requests finish within ctx's deadline.
func (s *HTTP) Shutdown(ctx context.Context) error {
	if err := s.server.Shutdown(ctx); err != nil {
		return fmt.Errorf("draining: %w", err)
	}
	return <-s.done
}

// Close immediately closes the listener and active connections.
func (s *HTTP) Close() error { return s.server.Close() }
