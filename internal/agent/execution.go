package agent

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/event"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/loop"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/protocol"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/types"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
	observability "github.com/open-cluster/oc-control-plane/internal/telemetry"
)

const (
	executionLease                = 30 * time.Second
	executionHeartbeat            = 3 * time.Second
	executionPoll                 = 500 * time.Millisecond
	chatExecutionTimeout          = 30 * time.Minute
	investigationExecutionTimeout = time.Hour
	chatMaxIterations             = 20 // Match the pinned AgentScope UnifiedAgent default.
	investigationMaxIterations    = 60
	completedReplyMarker          = "opencluster.completed_reply"
	limitedReplyMarker            = "opencluster.iteration_limit"
	checkpointModel               = "opencluster.model"
)

// ExecutionProfile supplies current authorized agent configuration for a claim.
// Injected models can start fresh work. Resuming inference requires a model
// built by NewChatModel, optionally behind a transparent ChatModelUnwrapper.
type ExecutionProfile struct {
	Config
	Input              func(context.Context) (string, error)
	slackInteractivity bool
}

type PrepareExecution func(context.Context, uuid.UUID, storage.AgentExecution) (ExecutionProfile, error)

func runExecutionWorker(ctx context.Context, db *storage.Database, wake <-chan struct{}, prepare PrepareExecution,
	logger *slog.Logger, modelSecret string, live *executionstate.Live,
) {
	for ctx.Err() == nil {
		org, execution, err := db.ClaimNextAgentExecution(ctx, executionLease)
		if err == nil {
			err = runClaimedExecution(ctx, db, org, execution, prepare, logger, modelSecret, live)
			if errors.Is(err, storage.ErrAgentLeaseLost) {
				observability.Recovery(ctx, "lease_lost")
			}
			if err == nil || errors.Is(err, storage.ErrAgentLeaseLost) {
				continue
			}
		}
		if logger != nil && ctx.Err() == nil && !errors.Is(err, storage.ErrAgentExecutionUnavailable) {
			logger.WarnContext(ctx, "durable agent work was interrupted",
				slog.String("org_id", org.String()), slog.String("execution_id", execution.ID.String()))
		}
		timer := time.NewTimer(executionPoll)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case _, open := <-wake:
			if !open {
				wake = nil
			}
		}
		timer.Stop()
	}
}

// Each claim applies the current runtime limits to the original start time.
func executionLimits(execution storage.AgentExecution) (deadline time.Time, maxIterations int) {
	start := execution.StartedAt.Add(execution.ParkedDuration())
	if execution.InvestigationID != uuid.Nil {
		return start.Add(investigationExecutionTimeout), investigationMaxIterations
	}
	return start.Add(chatExecutionTimeout), chatMaxIterations
}

func runClaimedExecution(processCtx context.Context, db *storage.Database, org uuid.UUID, execution storage.AgentExecution,
	prepare PrepareExecution, logger *slog.Logger, modelSecret string, live *executionstate.Live,
) error {
	ctx, revoke := context.WithCancelCause(processCtx)
	monitored := make(chan struct{})
	go func(claim storage.AgentExecution) {
		defer close(monitored)
		renewExecution(ctx, db, org, claim, revoke)
	}(execution)
	defer func() {
		revoke(nil)
		<-monitored
	}()
	saver := db.AgentStateSaver(org, execution)
	restoreCtx, cancelRestore := context.WithTimeout(ctx, executionLease)
	checkpoint, writer, err := saver.Restore(restoreCtx)
	cancelRestore()
	if err == nil {
		err = saver.ValidateAskUserResume(checkpoint)
	}
	if errors.Is(err, storage.ErrAgentCheckpoint) {
		execution.TerminalReason = "invalid_checkpoint"
		return failAgentExecution(ctx, db, org, execution, investigation.Usage{})
	}
	if err != nil {
		return err
	}

	deadline, maxIterations := executionLimits(execution)
	recovering := writer == execution.ID
	var recoveredUsage investigation.Usage
	if recovering {
		observability.Recovery(ctx, "checkpoint")
		recovery := checkpoint.ReplyRecovery
		if recovery == nil ||
			recovery.Version != 1 ||
			recovery.ReplyID == "" ||
			recovery.ReplyID != checkpoint.ReplyID ||
			recovery.NextIteration < 0 {
			execution.TerminalReason = "invalid_checkpoint"
			return failAgentExecution(ctx, db, org, execution, investigation.Usage{})
		}

		recoveredUsage = checkpointUsage(checkpoint)
		// AgentScope cannot resume past a lower cap after a deployment.
		if recovery.Active && recovery.NextIteration > maxIterations {
			execution.TerminalReason = "iteration_limit"
			return failAgentExecution(ctx, db, org, execution, recoveredUsage)
		}
		if !recovery.Active {
			if limitedReply(checkpoint) {
				execution.TerminalReason = "iteration_limit"
			} else if !completedReply(checkpoint) {
				execution.TerminalReason = "model_error"
				return failAgentExecution(ctx, db, org, execution, recoveredUsage)
			}
			if execution.InvestigationID == uuid.Nil {
				return finishChatReply(ctx, db, org, execution, checkpoint, recoveredUsage, modelSecret)
			}
		}
	}

	runCtx, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	if runCtx.Err() != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		execution.TerminalReason = "deadline_exceeded"
		return failAgentExecution(ctx, db, org, execution, recoveredUsage)
	}

	if !recovering && execution.MessageSequence == 1 {
		titleCtx, cancel := context.WithTimeout(runCtx, time.Second)
		_ = db.ScheduleChatTitle(titleCtx, org, execution.ConversationID)
		cancel()
	}
	profile, err := prepare(runCtx, org, execution)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		execution.TerminalReason = failureReason(runCtx, err)
		return failAgentExecution(ctx, db, org, execution, recoveredUsage)
	}
	modelIdentity := checkpointIdentity(profile.Model)
	if checkpoint != nil {
		if saved, _ := checkpoint.MiddlewareState[checkpointModel].(string); modelIdentity == "" || saved != modelIdentity {
			if recovering {
				if logger != nil {
					logger.WarnContext(ctx, "agent checkpoint does not match the execution model",
						slog.String("org_id", org.String()), slog.String("execution_id", execution.ID.String()))
				}
				execution.TerminalReason = "invalid_checkpoint"
				return failAgentExecution(ctx, db, org, execution, recoveredUsage)
			}
			restored := *checkpoint
			restored.Context = portableChatHistory(checkpoint.Context)
			checkpoint = &restored
		}
		if err := saver.RestoreAttachments(runCtx, checkpoint); err != nil {
			if errors.Is(err, attachment.ErrStorageUnavailable) || errors.Is(err, attachment.ErrUnavailable) {
				return attachmentFailure(ctx, db, org, execution, recoveredUsage, err)
			}
			if errors.Is(err, storage.ErrAgentCheckpoint) || runCtx.Err() != nil {
				execution.TerminalReason = failureReason(runCtx, err)
				return failAgentExecution(ctx, db, org, execution, recoveredUsage)
			}
			return err
		}
	}
	lifecycle := &executionReply{
		AgentStateSaver: saver,
		modelSecret:     modelSecret,
		modelIdentity:   modelIdentity,
		maxIterations:   maxIterations,
		done:            make(chan struct{}),
	}
	if logger != nil {
		lifecycle.logger = logger.With(slog.String("org_id", org.String()), slog.String("execution_id", execution.ID.String()))
	}
	profile.SessionID = execution.SessionID()
	profile.MaxIterations = maxIterations
	profile.StateSaver = lifecycle
	if execution.ConversationID != uuid.Nil {
		var interrupt context.CancelCauseFunc
		runCtx, interrupt = context.WithCancelCause(runCtx)
		defer interrupt(nil)
		profile.boundaryInput = chatSteeringBoundary(db, org, execution, saver, interrupt)
	}
	profile.Hooks = append(slices.Clone(profile.Hooks), lifecycle)

	agent, err := NewAgent(profile.Config, checkpoint)
	if err != nil {
		execution.TerminalReason = failureReason(runCtx, err)
		return failAgentExecution(ctx, db, org, execution, recoveredUsage)
	}
	reply := claimedReply{
		db:             db,
		org:            org,
		execution:      execution,
		runtime:        agent,
		lifecycle:      lifecycle,
		recovering:     recovering,
		recoveredUsage: recoveredUsage,
		modelSecret:    modelSecret,
		live:           live,
	}
	if execution.ConversationID != uuid.Nil {
		return reply.runChat(processCtx, ctx, runCtx, stop, profile)
	}
	return reply.runInvestigator(processCtx, ctx, runCtx, profile.Input, checkpoint)
}

type claimedReply struct {
	db             *storage.Database
	org            uuid.UUID
	execution      storage.AgentExecution
	runtime        *agent.UnifiedAgent
	lifecycle      *executionReply
	recovering     bool
	recoveredUsage investigation.Usage
	modelSecret    string
	live           *executionstate.Live
}

// runNativeReply returns a terminal checkpoint for product publication. A nil
// checkpoint with no error means that the execution parked or committed failure.
func (r claimedReply) runNativeReply(
	processCtx, leaseCtx, runCtx context.Context,
	stop context.CancelFunc,
	input func(context.Context) (*message.Msg, error),
	publishText func(string, string),
	askUser func(event.RequireExternalExecutionEvent) (bool, error),
) (*agent.AgentState, investigation.Usage, error) {
	var (
		stream <-chan event.Event
		err    error
		usage  = r.recoveredUsage
	)
	if r.recovering && errors.Is(context.Cause(runCtx), errReportReserve) {
		return nil, usage, errReportReserve
	}
	if runCtx.Err() != nil {
		r.execution.TerminalReason = failureReason(runCtx, runCtx.Err())
		return nil, r.recoveredUsage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, r.recoveredUsage)
	}
	if r.recovering {
		if err := r.db.RenewAgentExecution(runCtx, r.org, r.execution, executionLease); err != nil {
			return nil, usage, err
		}
		stream, err = r.runtime.ResumeReplyStream(runCtx)
	} else {
		msg, inputErr := input(runCtx)
		if errors.Is(inputErr, attachment.ErrStorageUnavailable) || errors.Is(inputErr, attachment.ErrUnavailable) {
			return nil, usage, attachmentFailure(leaseCtx, r.db, r.org, r.execution, usage, inputErr)
		}
		if errors.Is(inputErr, authz.ErrNotAMember) || errors.Is(inputErr, storage.ErrAgentToolRunUnavailable) ||
			errors.Is(inputErr, errChatHistoryCompaction) || runCtx.Err() != nil {
			r.execution.TerminalReason = failureReason(runCtx, inputErr)
			return nil, usage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, usage)
		}
		if inputErr != nil {
			return nil, usage, inputErr
		}
		stream, err = r.runtime.ReplyStreamMessage(runCtx, msg)
	}
	if err != nil {
		r.execution.TerminalReason = failureReason(runCtx, err)
		return nil, usage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, usage)
	}

	outcome, runErr := drainExecution(runCtx, stream, publishText, askUser, r.modelSecret)
	usage = r.recoveredUsage.Add(outcome.usage)
	if outcome.unsupportedInput || outcome.parked || runErr != nil {
		stop()
	}
	// The outward stream can close while native workers still own Tool calls.
	select {
	case <-processCtx.Done():
		return nil, usage, processCtx.Err()
	case <-r.lifecycle.done:
	}
	if outcome.parked {
		for range stream {
		}
		return nil, usage, nil
	}
	if leaseCtx.Err() != nil {
		return nil, usage, context.Cause(leaseCtx)
	}
	if cause := context.Cause(runCtx); errors.Is(cause, attachment.ErrStorageUnavailable) || errors.Is(cause, attachment.ErrUnavailable) {
		return nil, usage, attachmentFailure(leaseCtx, r.db, r.org, r.execution, usage, cause)
	}
	if outcome.unsupportedInput ||
		errors.Is(runErr, storage.ErrAgentCheckpoint) || errors.Is(runErr, authz.ErrNotAMember) {
		r.execution.TerminalReason = failureReason(runCtx, runErr)
		return nil, usage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, usage)
	}
	expired := errors.Is(runCtx.Err(), context.DeadlineExceeded)
	if runErr != nil && !expired {
		return nil, usage, runErr
	}
	// The deadline can race the last event. Reconcile durable output first.
	readCtx, cancel := context.WithTimeout(leaseCtx, executionLease)
	defer cancel()
	checkpoint, writer, err := r.lifecycle.Restore(readCtx)
	if err != nil {
		if errors.Is(err, storage.ErrAgentCheckpoint) {
			r.execution.TerminalReason = "invalid_checkpoint"
			return nil, usage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, usage)
		}
		return nil, usage, err
	}
	if expired {
		if writer == r.execution.ID && checkpoint != nil && (completedReply(checkpoint) || limitedReply(checkpoint)) {
			return checkpoint, usage, nil
		}
		if errors.Is(context.Cause(runCtx), errReportReserve) {
			return nil, usage, errReportReserve
		}
		r.execution.TerminalReason = "deadline_exceeded"
		return nil, usage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, usage)
	}
	if writer != r.execution.ID || checkpoint == nil || checkpoint.ReplyRecovery == nil || checkpoint.ReplyRecovery.Active {
		return nil, usage, errors.New("agent stream closed before its terminal checkpoint")
	}
	if outcome.limited && limitedReply(checkpoint) {
		return checkpoint, usage, nil
	}
	if !outcome.completed || !completedReply(checkpoint) {
		r.execution.TerminalReason = "model_error"
		return nil, usage, failAgentExecution(leaseCtx, r.db, r.org, r.execution, usage)
	}
	return checkpoint, usage, nil
}

func limitedReply(state *agent.AgentState) bool {
	return state.ReplyRecovery != nil && !state.ReplyRecovery.Active &&
		state.MiddlewareState[limitedReplyMarker] == state.ReplyID
}

func completedReply(state *agent.AgentState) bool {
	return state.ReplyRecovery != nil && !state.ReplyRecovery.Active &&
		state.MiddlewareState[completedReplyMarker] == state.ReplyID
}

func renewExecution(ctx context.Context, db *storage.Database, org uuid.UUID, execution storage.AgentExecution, revoke context.CancelCauseFunc) {
	renew := time.NewTicker(executionHeartbeat)
	defer renew.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-renew.C:
			heartbeat, cancel := context.WithTimeout(ctx, executionHeartbeat)
			err := db.RenewAgentExecution(heartbeat, org, execution, executionLease)
			cancel()
			if err != nil {
				revoke(err)
				return
			}
		}
	}
}

type executionOutcome struct {
	completed        bool
	limited          bool
	unsupportedInput bool
	parked           bool
	usage            investigation.Usage
}

func drainExecution(ctx context.Context, stream <-chan event.Event, publishText func(string, string),
	askUser func(event.RequireExternalExecutionEvent) (bool, error), modelSecret string,
) (executionOutcome, error) {
	var outcome executionOutcome
	preview := liveText{publish: publishText, secrets: modelSecretForms(modelSecret)}
	for {
		select {
		case <-ctx.Done():
			return outcome, context.Cause(ctx)
		case item, open := <-stream:
			if !open {
				return outcome, nil
			}
			switch item := item.(type) {
			case event.RequireUserConfirmEvent:
				outcome.unsupportedInput = true
				return outcome, nil
			case event.RequireExternalExecutionEvent:
				if askUser == nil || len(item.ToolCalls) != 1 || !strings.EqualFold(item.ToolCalls[0].Name, "AskUser") {
					outcome.unsupportedInput = true
					return outcome, nil
				}
				parked, err := askUser(item)
				if parked || err != nil {
					outcome.parked = parked
					return outcome, err
				}
			case event.ReplyEndEvent:
				outcome.completed = item.FinishedReason == types.ReplyCompleted && item.Error == nil
				outcome.limited = item.FinishedReason == types.ReplyExceedMaxIters && item.Error == nil
			case event.ModelCallStartEvent:
				preview.start(item.GetEventID())
			case event.TextBlockDeltaEvent:
				preview.append(item.Delta)
			case event.ModelCallEndEvent:
				observability.ModelUsage(ctx, int64(item.InputTokens), int64(item.OutputTokens), int64(item.CacheReadTokens), int64(item.CacheCreationTokens))
				outcome.usage.InputTokens += int64(item.InputTokens) + int64(item.CacheCreationTokens) + int64(item.CacheReadTokens)
				outcome.usage.OutputTokens += int64(item.OutputTokens)
			}
		}
	}
}

func attachmentFailure(ctx context.Context, db *storage.Database, org uuid.UUID, execution storage.AgentExecution, usage investigation.Usage, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if errors.Is(err, attachment.ErrUnavailable) {
		execution.TerminalReason = "attachment_unavailable"
		return failAgentExecution(ctx, db, org, execution, usage)
	}
	const maxAttempts = 3
	delay := time.Second << execution.AttachmentFailures
	deadline, _ := executionLimits(execution)
	if execution.AttachmentFailures < maxAttempts-1 && time.Now().Add(delay).Before(deadline) {
		err := db.RetryAttachmentRead(ctx, org, execution, delay)
		if err == nil {
			observability.Recovery(ctx, "attachment_retry")
		}
		return err
	}
	execution.TerminalReason = "attachment_storage_unavailable"
	return failAgentExecution(ctx, db, org, execution, usage)
}

func failureReason(ctx context.Context, err error) string {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, storage.ErrAgentCheckpoint):
		return "invalid_checkpoint"
	case errors.Is(err, authz.ErrNotAMember), errors.Is(err, storage.ErrAgentToolRunUnavailable), errors.Is(err, errChatHistoryCompaction):
		return "input_unavailable"
	default:
		return "model_error"
	}
}

func failAgentExecution(ctx context.Context, db *storage.Database, org uuid.UUID, execution storage.AgentExecution,
	usage investigation.Usage,
) error {
	if execution.TerminalReason == "" {
		execution.TerminalReason = "model_error"
	}
	return db.FinishAgentExecution(ctx, org, execution, executionstate.Failed, "", nil, usage)
}

type executionReply struct {
	loop.HookRunner
	*storage.AgentStateSaver
	logger        *slog.Logger
	modelIdentity string
	modelSecret   string
	completed     atomic.Bool
	maxIterations int
	done          chan struct{}
}

func (r *executionReply) OnStateTransition(from, to protocol.LoopState, _ int) {
	if from == protocol.StateInspect && to == protocol.StateExit {
		r.completed.Store(true)
	}
}

func (r *executionReply) AfterModelCall(_ protocol.LoopState, _ int, err error) {
	if r.logger != nil && errors.Is(err, errOpenRouterCredentialRejected) {
		r.logger.Warn(openRouterCredentialRejected)
	}
}

func (r *executionReply) OnLoopEnd(error) { close(r.done) }

func (r *executionReply) SaveState(ctx context.Context, session string, state *agent.AgentState) error {
	// An idle compaction has no active reply to resume. Admission remains
	// durable in Messages until the next native reply saves its checkpoint.
	if ctx.Value(chatHistoryCompaction{}) != nil {
		return nil
	}
	// The native inactive flag also covers errors and forced budget summaries.
	terminal := state.ReplyRecovery != nil && !state.ReplyRecovery.Active
	completed := terminal && r.completed.Load()
	// AgentScope saves the terminal checkpoint before emitting ReplyEnd.
	// A normal answer on the last allowed round still wins over exhaustion.
	limited := terminal && !completed && r.maxIterations > 0 && state.ReplyRecovery.NextIteration == r.maxIterations
	if state.MiddlewareState == nil && (r.modelIdentity != "" || completed || limited) {
		state.MiddlewareState = make(map[string]any)
	}
	if r.modelIdentity == "" {
		delete(state.MiddlewareState, checkpointModel)
	} else {
		state.MiddlewareState[checkpointModel] = r.modelIdentity
	}
	if completed {
		sanitizeAnswer(state, r.modelSecret)
		state.MiddlewareState[completedReplyMarker] = state.ReplyID
	} else if limited {
		sanitizeAnswer(state, r.modelSecret)
		state.MiddlewareState[limitedReplyMarker] = state.ReplyID
	}
	return r.AgentStateSaver.SaveState(ctx, session, state)
}

func checkpointUsage(state *agent.AgentState) investigation.Usage {
	if state != nil {
		for _, msg := range slices.Backward(state.Context) {
			if msg != nil && msg.ID == state.ReplyID && msg.Role == message.RoleAssistant && msg.Usage != nil {
				return investigation.Usage{
					InputTokens:  int64(msg.Usage.InputTokens) + int64(msg.Usage.CacheCreationInputTokens) + int64(msg.Usage.CacheInputTokens),
					OutputTokens: int64(msg.Usage.OutputTokens),
				}
			}
		}
	}
	return investigation.Usage{}
}
