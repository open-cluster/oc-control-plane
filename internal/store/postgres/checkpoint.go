package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

var ErrAgentCheckpoint = errors.New("agent checkpoint is invalid")

type AgentStateSaver struct {
	organization uuid.UUID
	database     *Database
	execution    AgentExecution
	threadCursor atomic.Uint64
}

var _ agent.StateSaver = (*AgentStateSaver)(nil)

func (p *Database) AgentStateSaver(organization uuid.UUID, execution AgentExecution) *AgentStateSaver {
	return &AgentStateSaver{
		database:     p,
		organization: organization,
		execution:    execution,
	}
}

func (s *AgentStateSaver) SaveState(ctx context.Context, session string, state *agent.AgentState) error {
	if session != s.execution.SessionID() {
		return ErrAgentCheckpoint
	}
	checkpoint, err := encodeAgentCheckpoint(session, state)
	if err != nil {
		return err
	}
	var consumed bool
	err = s.database.withAgentLease(ctx, s.organization, s.execution, func(tx pgx.Tx) error {
		var err error
		consumed, err = s.acknowledgeAskUser(ctx, tx, state)
		if err != nil {
			return err
		}
		queries := s.database.queries.WithTx(tx)
		if err := s.markChatSteeringApplied(ctx, queries, state); err != nil {
			return err
		}
		return writeAgentCheckpoint(ctx, queries, s.organization, s.execution, checkpoint)
	})
	if err == nil {
		s.threadCursor.Store(state.ThreadCursor)
		if consumed {
			s.execution.pendingInput.Answer = nil
		}
	}
	return err
}

func encodeAgentCheckpoint(session string, state *agent.AgentState) ([]byte, error) {
	if !validAgentCheckpoint(session, state) {
		return nil, ErrAgentCheckpoint
	}
	checkpoint, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot encode native state", ErrAgentCheckpoint)
	}
	return checkpoint, nil
}

func writeAgentCheckpoint(ctx context.Context, queries *dbgen.Queries, org uuid.UUID, execution AgentExecution, checkpoint []byte) error {
	written, err := queries.SaveAgentCheckpoint(ctx, dbgen.SaveAgentCheckpointParams{
		OrgID:          org,
		SessionID:      execution.SessionID(),
		ExecutionID:    execution.ID,
		ConversationID: optionalUUID(execution.ConversationID),
		State:          checkpoint,
	})
	if err == nil && written != 1 {
		return ErrAgentLeaseLost
	}
	return err
}

func (s *AgentStateSaver) LoadState(ctx context.Context, session string) (*agent.AgentState, error) {
	if session != s.execution.SessionID() {
		return nil, ErrAgentCheckpoint
	}
	state, _, err := s.Restore(ctx)
	return state, err
}

// Restore returns the current writer, or uuid.Nil for committed Conversation context.
func (s *AgentStateSaver) Restore(ctx context.Context) (*agent.AgentState, uuid.UUID, error) {
	session := s.execution.SessionID()
	var state *agent.AgentState
	var writer uuid.UUID
	err := s.database.withAgentLease(ctx, s.organization, s.execution, func(tx pgx.Tx) error {
		row, err := s.database.queries.WithTx(tx).RestoreAgentCheckpoint(ctx, dbgen.RestoreAgentCheckpointParams{
			OrgID:          s.organization,
			SessionID:      session,
			ExecutionID:    s.execution.ID,
			ConversationID: optionalUUID(s.execution.ConversationID),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if json.Unmarshal(row.State, &state) != nil || !validAgentCheckpoint(session, state) {
			return ErrAgentCheckpoint
		}
		writer = uuid.UUID(row.WriterExecutionID.Bytes)
		return nil
	})
	if err != nil {
		return nil, uuid.Nil, err
	}
	if state != nil {
		s.threadCursor.Store(state.ThreadCursor)
	}
	return state, writer, nil
}

func (s *AgentStateSaver) ListSessions(ctx context.Context) ([]agent.SessionInfo, error) {
	state, _, err := s.Restore(ctx)
	if err != nil || state == nil {
		return nil, err
	}
	return []agent.SessionInfo{{SessionID: state.SessionID, Summary: state.Summary}}, nil
}

func (s *AgentStateSaver) DeleteSession(ctx context.Context, session string) error {
	if session != s.execution.SessionID() {
		return ErrAgentCheckpoint
	}
	return s.database.withAgentLease(ctx, s.organization, s.execution, func(tx pgx.Tx) error {
		return s.database.queries.WithTx(tx).DeleteAgentSessionCheckpoint(ctx, dbgen.DeleteAgentSessionCheckpointParams{
			OrgID:       s.organization,
			SessionID:   session,
			ExecutionID: s.execution.ID,
		})
	})
}

func finishAgentCheckpoint(ctx context.Context, queries *dbgen.Queries, org uuid.UUID, execution AgentExecution, status executionstate.Status) error {
	switch status {
	case executionstate.Completed:
		if execution.ConversationID == uuid.Nil {
			return nil
		}
		// Promotion and removal of the previous Conversation snapshot commit with the outcome.
		if err := queries.DeletePreviousConversationCheckpoint(ctx, dbgen.DeletePreviousConversationCheckpointParams{
			OrgID:          org,
			ConversationID: execution.ConversationID,
			SessionID:      execution.SessionID(),
			ExecutionID:    execution.ID,
		}); err != nil {
			return err
		}
		return queries.PromoteConversationCheckpoint(ctx, dbgen.PromoteConversationCheckpointParams{
			OrgID:       org,
			SessionID:   execution.SessionID(),
			ExecutionID: execution.ID,
		})
	case executionstate.Failed, executionstate.Cancelled:
		return queries.DeleteExecutionCheckpoint(ctx, dbgen.DeleteExecutionCheckpointParams{
			OrgID: org, ExecutionID: execution.ID,
		})
	default:
		return nil
	}
}

func validAgentCheckpoint(session string, state *agent.AgentState) bool {
	if state == nil || state.SessionID != session ||
		state.SchemaVersion < 1 || state.SchemaVersion > agent.StateSchemaVersion {
		return false
	}
	for _, msg := range state.Context {
		if msg == nil {
			return false
		}
	}
	return true
}
