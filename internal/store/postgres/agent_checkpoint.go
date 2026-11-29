package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var ErrAgentCheckpoint = errors.New("agent checkpoint is invalid")

type AgentStateSaver struct {
	organization uuid.UUID
	database     *Database
	execution    AgentExecution
}

var _ agent.StateSaver = (*AgentStateSaver)(nil)

func (p *Database) AgentStateSaver(organization uuid.UUID, execution AgentExecution) *AgentStateSaver {
	return &AgentStateSaver{database: p, organization: organization, execution: execution}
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
		return writeAgentCheckpoint(ctx, tx, s.organization, s.execution, checkpoint)
	})
	if err == nil && consumed {
		s.execution.pendingInput.Answer = nil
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

func writeAgentCheckpoint(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution, checkpoint []byte) error {
	written, err := tx.Exec(ctx, `
		INSERT INTO agent_checkpoint AS c (org_id, session_id, writer_execution_id, conversation_id, state)
		VALUES ($1, $2, $3, $4, $5::jsonb)
		ON CONFLICT (org_id, session_id, committed)
		DO UPDATE SET state = excluded.state
		 WHERE c.writer_execution_id = excluded.writer_execution_id`,
		org, execution.SessionID(), execution.ID, nullableUUID(execution.checkpointConversation()), checkpoint)
	if err == nil && written.RowsAffected() != 1 {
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
	var writer uuid.NullUUID
	err := s.database.withAgentLease(ctx, s.organization, s.execution, func(tx pgx.Tx) error {
		var checkpoint []byte
		err := tx.QueryRow(ctx, `
			SELECT state, writer_execution_id FROM agent_checkpoint
			 WHERE org_id = $1 AND session_id = $2
			   AND (writer_execution_id = $3 OR (writer_execution_id IS NULL AND conversation_id = $4))
			 ORDER BY writer_execution_id NULLS LAST LIMIT 1`,
			s.organization, session, s.execution.ID, nullableUUID(s.execution.checkpointConversation())).Scan(&checkpoint, &writer)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if json.Unmarshal(checkpoint, &state) != nil || !validAgentCheckpoint(session, state) {
			return ErrAgentCheckpoint
		}
		return nil
	})
	if err != nil {
		return nil, uuid.Nil, err
	}
	return state, writer.UUID, nil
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
		_, err := tx.Exec(ctx, `DELETE FROM agent_checkpoint WHERE org_id = $1 AND session_id = $2 AND writer_execution_id = $3`,
			s.organization, session, s.execution.ID)
		return err
	})
}

// The Conversation lock and claim eligibility serialize this reset with legacy promotion.
func discardLegacySlackCheckpoint(ctx context.Context, tx pgx.Tx, org, conversationID uuid.UUID) error {
	_, err := tx.Exec(ctx, `DELETE FROM agent_checkpoint checkpoint USING conversation c
		WHERE checkpoint.org_id = $1 AND checkpoint.conversation_id = $2 AND checkpoint.committed
		  AND c.org_id = checkpoint.org_id AND c.conversation_id = checkpoint.conversation_id AND c.source = 'slack'
		  AND NOT EXISTS (SELECT 1 FROM agent_execution chat
		     WHERE chat.org_id = checkpoint.org_id AND chat.conversation_id = checkpoint.conversation_id
		       AND chat.status = 'completed')`, org, conversationID)
	return err
}

func finishAgentCheckpoint(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution, status AgentExecutionStatus) error {
	switch status {
	case AgentExecutionCompleted:
		conversationID := execution.checkpointConversation()
		if conversationID == uuid.Nil {
			return nil
		}
		// Promotion and removal of the previous Conversation snapshot commit with the outcome.
		if _, err := tx.Exec(ctx, `
			DELETE FROM agent_checkpoint WHERE org_id = $1 AND conversation_id = $2
			  AND writer_execution_id IS NULL AND EXISTS (
			      SELECT 1 FROM agent_checkpoint WHERE org_id = $1 AND session_id = $3 AND writer_execution_id = $4)`,
			org, conversationID, execution.SessionID(), execution.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE agent_checkpoint SET writer_execution_id = NULL, committed = true
			WHERE org_id = $1 AND session_id = $2 AND writer_execution_id = $3`,
			org, execution.SessionID(), execution.ID)
		return err
	case AgentExecutionFailed, AgentExecutionCancelled:
		_, err := tx.Exec(ctx, `DELETE FROM agent_checkpoint WHERE org_id = $1 AND writer_execution_id = $2`, org, execution.ID)
		return err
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
