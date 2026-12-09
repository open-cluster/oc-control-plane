package jobs

import (
	"context"
	"errors"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/riverqueue/river"

	"github.com/open-cluster/oc-control-plane/internal/agent"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func chatTitleWorker(db *storage.Database, chatModel model.ChatModel, modelSecret string) river.Worker[storage.ChatTitleJob] {
	return river.WorkFunc(func(ctx context.Context, job *river.Job[storage.ChatTitleJob]) error {
		if chatModel == nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		org, id := job.Args.OrgID, job.Args.ConversationID
		input, err := db.PrepareChatTitle(ctx, org, id)
		if errors.Is(err, authz.ErrNotAMember) {
			return nil
		}
		if err != nil {
			return errors.New("could not read the first chat message")
		}
		if input == "" {
			return nil
		}
		title := agent.GenerateChatTitle(ctx, chatModel, modelSecret, input)
		if title == "" {
			return nil
		}
		err = db.SetAutomaticChatTitle(ctx, org, id, conversation.FallbackTitle(input), title)
		if err != nil && !errors.Is(err, authz.ErrNotAMember) {
			return errors.New("could not publish the chat title")
		}
		return nil
	})
}

func postmortemGenerationWorker(db *storage.Database, chatModel model.ChatModel, modelSecret string) river.Worker[storage.PostmortemGenerationJob] {
	generate := agent.PostmortemDraft(chatModel, modelSecret)
	return river.WorkFunc(func(ctx context.Context, job *river.Job[storage.PostmortemGenerationJob]) error {
		if err := db.RunPostmortemGeneration(ctx, job.Args.OrgID, job, generate); err != nil {
			return errors.New("could not process postmortem generation")
		}
		return nil
	})
}
