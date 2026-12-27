package agent

import (
	"context"
	"errors"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/types"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func chatSteeringBoundary(db *storage.Database, org uuid.UUID, execution storage.AgentExecution,
	saver *storage.AgentStateSaver, interrupt context.CancelCauseFunc,
) agent.BoundaryInput {
	return func(ctx context.Context) (*agent.ThreadUpdate, error) {
		cursor := saver.ThreadCursor()
		through, rows, err := db.AgentChatSteering(ctx, org, execution, int64(cursor))
		if errors.Is(err, attachment.ErrStorageUnavailable) || errors.Is(err, attachment.ErrUnavailable) {
			// AgentScope preserves the active reply only for an interruption.
			interrupt(err)
		}
		if err != nil || uint64(through) == cursor {
			return nil, err
		}
		update := &agent.ThreadUpdate{
			Cursor:   uint64(through),
			Messages: make([]*message.Msg, 0, len(rows)),
		}
		for _, row := range rows {
			msg := chatMessage(row.Text, row.Attachments)
			msg.Metadata = types.JSONObject{agent.ThreadSeqMetadataKey: uint64(row.Sequence)}
			update.Messages = append(update.Messages, msg)
		}
		return update, nil
	}
}
