package storage

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type chatSnapshotWatches struct {
	mu      sync.Mutex
	streams map[string]map[chan struct{}]struct{}
}

// WatchChatSnapshot returns coalesced hints to reread the durable snapshot.
func (p *Database) WatchChatSnapshot(org, executionID uuid.UUID) (<-chan struct{}, func()) {
	key := chatSnapshotKey(org, executionID)
	wake := make(chan struct{}, 1)
	watches := &p.chatSnapshots
	watches.mu.Lock()
	if watches.streams == nil {
		watches.streams = make(map[string]map[chan struct{}]struct{})
	}
	if watches.streams[key] == nil {
		watches.streams[key] = make(map[chan struct{}]struct{})
	}
	watches.streams[key][wake] = struct{}{}
	watches.mu.Unlock()

	return wake, func() {
		watches.mu.Lock()
		defer watches.mu.Unlock()
		delete(watches.streams[key], wake)
		if len(watches.streams[key]) == 0 {
			delete(watches.streams, key)
		}
	}
}

func chatSnapshotKey(org, executionID uuid.UUID) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(org.String()+"/"+executionID.String())))
}

// notifyChatSnapshot sends a best-effort hint after a committed change.
func (p *Database) notifyChatSnapshot(ctx context.Context, org, executionID uuid.UUID) {
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	_, _ = p.pool.Exec(ctx, "SELECT pg_notify('oc_chat_snapshot', $1)", chatSnapshotKey(org, executionID))
}

// ListenChatSnapshots routes wake-up hints from one PostgreSQL session.
func (p *Database) ListenChatSnapshots(ctx context.Context, logger *slog.Logger) {
	for ctx.Err() == nil {
		p.listenChatSnapshots(ctx)
		if ctx.Err() != nil {
			return
		}
		logger.DebugContext(ctx, "Chat snapshot notifications unavailable, using periodic reads")
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (p *Database) listenChatSnapshots(ctx context.Context) {
	connect, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// LISTEN must stay on one session without taking a connection from the query pool.
	conn, err := pgx.ConnectConfig(connect, p.pool.Config().ConnConfig)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(connect, "LISTEN oc_chat_snapshot"); err != nil {
		return
	}
	cancel()

	watches := &p.chatSnapshots
	watches.mu.Lock()
	// A snapshot may have changed while the listener was disconnected.
	for _, streams := range watches.streams {
		wakeChatStreams(streams)
	}
	watches.mu.Unlock()

	for ctx.Err() == nil {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return
		}
		watches.mu.Lock()
		wakeChatStreams(watches.streams[notification.Payload])
		watches.mu.Unlock()
	}
}

func wakeChatStreams(streams map[chan struct{}]struct{}) {
	for wake := range streams {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}
