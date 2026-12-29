package agent

import (
	"context"
	"log/slog"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

// PrepareAgentExecution builds the authorized profile for each claimed execution.
func PrepareAgentExecution(
	db *storage.Database, catalog integrations.Catalog, sealer seal.Sealer, logger *slog.Logger,
	chatModel model.ChatModel, slackInteractivity bool,
) PrepareExecution {
	return func(ctx context.Context, org uuid.UUID, execution storage.AgentExecution) (ExecutionProfile, error) {
		profile := ExecutionProfile{
			Config: Config{
				Name:         "chat",
				Instructions: ChatInstructions,
				Model:        chatModel,
			},
			slackInteractivity: slackInteractivity,
		}
		if execution.InvestigationID != uuid.Nil {
			profile.Name = "investigator"
			profile.Instructions = InvestigationInstructions
		} else if execution.RequestedReplyFormat == executionstate.OpenUIFormat {
			profile.Instructions += "\n\n" + openUIInstructions
		}
		if err := profile.UseIntegrationTools(ctx, db, catalog, sealer, logger, org, execution); err != nil {
			return ExecutionProfile{}, err
		}
		return profile, nil
	}
}
