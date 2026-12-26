package storage

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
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
	// Retain server-owned block IDs without copying file bytes into every checkpoint.
	saved := *state
	saved.Context = slices.Clone(state.Context)
	for i, msg := range state.Context {
		if msg.Role != message.RoleUser {
			continue
		}
		for j, block := range msg.Content {
			if !strings.HasPrefix(block.GetID(), attachmentPrefix) {
				continue
			}
			if saved.Context[i] == msg {
				clone := *msg
				clone.Content = slices.Clone(msg.Content)
				saved.Context[i] = &clone
			}
			saved.Context[i].Content[j] = message.TextBlock{Type: "text", ID: block.GetID()}
		}
	}
	checkpoint, err := json.Marshal(&saved)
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
	if err == nil && state != nil {
		err = s.RestoreAttachments(ctx, state)
	}
	return state, err
}

// Restore reads reference-only state. Publication never requires attachment bytes.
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
		if _, _, err := checkpointAttachments(state); err != nil {
			return nil, uuid.Nil, err
		}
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
			OrgID:       org,
			ExecutionID: execution.ID,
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

const attachmentPrefix = "attachment/"

func (p *Database) chatAttachmentBlocks(
	ctx context.Context, org, chat uuid.UUID, sequences []int64, ids []uuid.UUID,
	interrupted map[int64]*InterruptedChatInput,
) (map[int64][]message.ContentBlock, error) {
	if len(sequences) == 0 && len(ids) == 0 {
		return nil, nil
	}
	rows, err := p.queries.ChatAttachments(ctx, dbgen.ChatAttachmentsParams{
		OrgID:     org,
		Chat:      chat,
		Sequences: sequences,
		Ids:       ids,
	})
	if err != nil {
		return nil, err
	}
	blocks := make(map[int64][]message.ContentBlock)
	for _, row := range rows {
		data, err := p.attachmentContent(ctx, org, row.AttachmentID, row.StorageLocation, row.SizeBytes, row.Content, true)
		if err == nil && row.StorageLocation != "" {
			file, validationErr := attachment.New(row.Filename, data)
			if validationErr != nil || file.MediaType != row.MediaType {
				err = attachment.ErrUnavailable
			}
		}
		if err != nil {
			if previous := interrupted[row.Sequence]; previous != nil && ctx.Err() == nil {
				previous.AttachmentUnavailable = true
				continue
			}
			return nil, err
		}
		id := attachmentPrefix + row.AttachmentID.String()
		var block message.ContentBlock
		if row.MediaType == "text/plain" {
			block = message.TextBlock{Type: "text", ID: id, Text: "\n" + row.Filename + "\n" + string(data)}
		} else {
			block = message.DataBlock{
				Type: "data",
				ID:   id,
				Name: row.Filename,
				Source: message.Base64Source{
					Type:      "base64",
					MediaType: row.MediaType,
					Data:      base64.StdEncoding.EncodeToString(data),
				},
			}
		}
		blocks[row.Sequence] = append(blocks[row.Sequence], block)
	}
	return blocks, nil
}

func checkpointAttachments(state *agent.AgentState) ([]uuid.UUID, map[string]*message.ContentBlock, error) {
	var ids []uuid.UUID
	targets := make(map[string]*message.ContentBlock)
	for _, msg := range state.Context {
		if msg.Role != message.RoleUser {
			continue
		}
		for i, block := range msg.Content {
			raw, found := strings.CutPrefix(block.GetID(), attachmentPrefix)
			if !found {
				continue
			}
			id, err := uuid.Parse(raw)
			if err != nil || id == uuid.Nil || raw != id.String() || targets[block.GetID()] != nil {
				return nil, nil, ErrAgentCheckpoint
			}
			ids = append(ids, id)
			targets[block.GetID()] = &msg.Content[i]
		}
	}
	return ids, targets, nil
}

func (s *AgentStateSaver) RestoreAttachments(ctx context.Context, state *agent.AgentState) error {
	ids, targets, err := checkpointAttachments(state)
	if err != nil || len(ids) == 0 {
		return err
	}
	blocks, err := s.database.chatAttachmentBlocks(ctx, s.organization, s.execution.ConversationID, nil, ids, nil)
	if err != nil {
		return err
	}
	for _, files := range blocks {
		for _, block := range files {
			target := targets[block.GetID()]
			if target == nil {
				return ErrAgentCheckpoint
			}
			*target = block
			delete(targets, block.GetID())
		}
	}
	if len(targets) != 0 {
		return attachment.ErrUnavailable
	}
	return nil
}
