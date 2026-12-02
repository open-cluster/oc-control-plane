package app

import (
	"context"
	"log/slog"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/ai"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

const ollamaContextSize = 32_768

func prepareAgentExecution(
	db *storage.Database, catalog integrations.Catalog, sealer seal.Sealer, logger *slog.Logger,
	chatModel model.ChatModel, slackInteractivity bool,
) PrepareExecution {
	return func(ctx context.Context, org uuid.UUID, execution storage.AgentExecution) (ExecutionProfile, error) {
		profile := ExecutionProfile{Config: ai.Config{
			Name:         "chat",
			Instructions: ai.ChatInstructions,
			Model:        chatModel,
		}, slackInteractivity: slackInteractivity}
		if execution.InvestigationID != uuid.Nil {
			profile.Name = "investigator"
			profile.Instructions = ai.InvestigationInstructions
		}
		if err := profile.UseIntegrationTools(ctx, db, catalog, sealer, logger, org, execution); err != nil {
			return ExecutionProfile{}, err
		}
		return profile, nil
	}
}
