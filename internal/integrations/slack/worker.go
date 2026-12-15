package slack

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/seal"
)

const (
	flushInterval = 900 * time.Millisecond
	retryBase     = 2 * time.Second
	retryCeiling  = 2 * time.Minute
	maxAttempts   = 8
	leaseDuration = 2 * time.Minute
	settleTimeout = 2 * time.Second
)

type Reply struct {
	ID              uuid.UUID
	ClaimToken      uuid.UUID
	LeaseExpiresAt  time.Time
	Organization    uuid.UUID
	Integration     uuid.UUID
	Channel         string
	Thread          string
	MessageTS       string
	DeliveredDigest []byte
	PostingStarted  bool
	Attempts        int
}

var ErrReplyClaimLost = errors.New("slack reply claim lost")

type Replies interface {
	ClaimSlackReplies(context.Context, int, time.Duration) ([]Reply, error)
	SlackReplySnapshot(context.Context, uuid.UUID, Reply) (execution.Snapshot, error)
	BeginSlackReplyPost(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error
	AdvanceSlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, []byte) error
	CompleteSlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error
	RetrySlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, time.Time, string, bool) error
	ReleaseSlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, time.Time) error
	RecordCollaborationWrite(context.Context, uuid.UUID, uuid.UUID, string) error
	Integration(context.Context, uuid.UUID, uuid.UUID) (integrations.Integration, error)
	RecordCredentialUnseal(context.Context, uuid.UUID, uuid.UUID, string) error
}

type Worker struct {
	Replies  Replies
	Live     *execution.Live
	Client   *Client
	Sealer   seal.Sealer
	Logger   *slog.Logger
	Counters Instruments
	Interval time.Duration
	Batch    int
}

func (w Worker) Run(ctx context.Context) {
	interval := w.Interval
	if interval <= 0 {
		interval = time.Second
	}
	batch := w.Batch
	if batch <= 0 {
		batch = 8
	}
	for ctx.Err() == nil {
		for range batch {
			claimed, err := w.Replies.ClaimSlackReplies(ctx, 1, leaseDuration)
			if err != nil {
				w.logError(ctx, "claiming Slack replies", err)
				break
			}
			if len(claimed) == 0 {
				break
			}
			reply := claimed[0]
			attempt, cancel := context.WithDeadline(ctx, reply.LeaseExpiresAt)
			w.answer(attempt, reply)
			cancel()
		}
		select {
		case <-ctx.Done():
		case <-time.After(interval):
		}
	}
}

func (w Worker) answer(ctx context.Context, reply Reply) {
	if reply.PostingStarted {
		w.retry(ctx, reply, "Slack post outcome unknown", true, nil)
		return
	}
	snapshot, err := w.Replies.SlackReplySnapshot(ctx, reply.Organization, reply)
	if err != nil {
		if !errors.Is(err, ErrReplyClaimLost) {
			w.retry(ctx, reply, "could not read the Slack reply", false, nil)
		}
		return
	}

	snapshot, changed := w.Live.Apply(reply.Organization, snapshot)
	text := replyText(snapshot)
	// A commit can remove live text after the running snapshot was read.
	// Keep an existing preview until the next poll reads the committed reply.
	if w.Live != nil && changed == nil && snapshot.Status == execution.Running &&
		snapshot.LeaseToken != uuid.Nil && reply.MessageTS != "" {
		text = ""
	}
	var action string
	visible := text
	if snapshot.PendingInput != nil {
		action = snapshot.ExecutionID.String() + "/" + snapshot.PendingInput.OccurrenceID.String()
		visible += "\x00" + action
	}
	digest := sha256.Sum256([]byte(visible))
	if text != "" && !bytes.Equal(digest[:], reply.DeliveredDigest) && !w.deliver(ctx, reply, text, action, digest[:]) {
		return
	}
	if snapshot.Terminal() {
		err := w.Replies.CompleteSlackReply(ctx, reply.Organization, reply.ID, reply.ClaimToken)
		if err != nil {
			w.logError(ctx, "completing Slack reply", err)
			return
		}
		w.Counters.countReply(ctx, replyAnswered)
		return
	}
	w.logError(ctx, "releasing Slack reply", w.Replies.ReleaseSlackReply(ctx,
		reply.Organization, reply.ID, reply.ClaimToken, time.Now().Add(flushInterval)))
}

func replyText(snapshot execution.Snapshot) string {
	switch snapshot.Status {
	case execution.Completed:
		if snapshot.Message != nil && snapshot.Message.Text != "" {
			return snapshot.Message.Text
		}
	case execution.Failed:
		return "OpenCluster could not complete this reply."
	case execution.Cancelled:
		return "This reply was cancelled."
	case execution.NeedsInput:
		if snapshot.PendingInput != nil {
			return "OpenCluster has a question for the person who asked."
		}
		return ""
	case execution.Running:
		if snapshot.DraftText != "" {
			return "Working on this reply…\n\n" + snapshot.DraftText
		}
		for _, activity := range snapshot.Tools {
			if activity.Status == "running" {
				return "Reading " + activity.Tool + "…"
			}
		}
		return "Working on this reply…"
	default:
		return ""
	}
	return "OpenCluster could not complete this reply."
}

func (w Worker) deliver(ctx context.Context, reply Reply, text, action string, digest []byte) bool {
	token, err := w.credential(ctx, reply)
	if err != nil {
		w.retry(ctx, reply, "the Slack integration is unavailable", false, nil)
		return false
	}
	messageTS := reply.MessageTS
	first := messageTS == ""
	request, cancel := context.WithDeadline(ctx, minTime(time.Now().Add(requestTimeout), reply.LeaseExpiresAt.Add(-settleTimeout)))
	defer cancel()
	if first {
		if err := w.Replies.BeginSlackReplyPost(ctx, reply.Organization, reply.ID, reply.ClaimToken); err != nil {
			w.logError(ctx, "fencing the first Slack post", err)
			return false
		}
		messageTS, err = w.Client.PostReply(request, token, reply.Channel, reply.Thread, text, action)
	} else {
		err = w.Client.UpdateReply(request, token, reply.Channel, messageTS, text, action)
	}
	settle, cancelSettlement := context.WithDeadline(context.WithoutCancel(ctx),
		minTime(time.Now().Add(settleTimeout), reply.LeaseExpiresAt))
	defer cancelSettlement()
	if err != nil {
		switch {
		case !first:
			w.retry(settle, reply, "Slack could not update the reply", false, err)
		case errors.Is(err, errRequestNotSent):
			w.retry(settle, reply, "Slack reply was not sent", false, err)
		case postDefinitelyRejected(err):
			w.retry(settle, reply, "Slack refused the reply", false, err)
		default:
			w.retry(settle, reply, "Slack post outcome unknown", true, err)
		}
		return false
	}
	if err := w.Replies.AdvanceSlackReply(settle, reply.Organization, reply.ID, reply.ClaimToken, messageTS, digest); err != nil {
		w.logError(ctx, "recording Slack reply delivery", err)
		return false
	}
	if first {
		w.logError(settle, "auditing Slack collaboration write",
			w.Replies.RecordCollaborationWrite(settle, reply.Organization, reply.Integration, reply.Channel))
	}
	return true
}

func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}

func (w Worker) credential(ctx context.Context, reply Reply) (string, error) {
	integration, err := w.Replies.Integration(ctx, reply.Organization, reply.Integration)
	if err != nil {
		return "", err
	}
	if integration.Disconnected || integration.Status != integrations.StatusVerified || integration.Installation == nil ||
		!integration.Installation.Key.Complete() || len(integration.CredentialSealed) == 0 {
		return "", errors.New("the Slack installation is unavailable")
	}
	if err := w.Replies.RecordCredentialUnseal(ctx, reply.Organization, integration.ID, "slack reply"); err != nil {
		return "", errors.New("slack credential access could not be audited")
	}
	return w.Sealer.Open(integration.CredentialSealed, integrations.CredentialBinding(integration.ID))
}

func (w Worker) retry(ctx context.Context, reply Reply, note string, terminal bool, cause error) {
	giveUp := terminal || reply.Attempts+1 >= maxAttempts
	wait := min(retryBase<<min(reply.Attempts, 6), retryCeiling)
	wait += time.Duration(rand.Int64N(int64(wait/2) + 1))
	var limited rateLimitError
	if errors.As(cause, &limited) {
		wait = max(wait, limited.wait)
	}
	at := time.Now().Add(wait)
	if err := w.Replies.RetrySlackReply(ctx, reply.Organization, reply.ID, reply.ClaimToken, at, note, giveUp); err != nil {
		w.logError(ctx, "rescheduling Slack reply", err)
		return
	}
	outcome, level := replyRetried, slog.LevelWarn
	if giveUp {
		outcome, level = replyAbandoned, slog.LevelError
	}
	w.Counters.countReply(ctx, outcome)
	w.Logger.Log(ctx, level, "Slack reply delivery interrupted",
		slog.String("org_id", reply.Organization.String()), slog.String("reply_id", reply.ID.String()),
		slog.Int("attempts", reply.Attempts+1), slog.Bool("terminal", giveUp), slog.String("note", note))
}

func (w Worker) logError(ctx context.Context, action string, err error) {
	if err != nil && ctx.Err() == nil && !errors.Is(err, ErrReplyClaimLost) {
		w.Logger.ErrorContext(ctx, action, slog.String("error", err.Error()))
	}
}
