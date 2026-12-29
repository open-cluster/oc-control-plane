package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/loop"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/permission"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/tool"
)

// Config supplies the profile and host-owned session identity for one agent.
type Config struct {
	Name                string
	Instructions        string
	ProjectInstructions func(context.Context) (string, error)
	SessionID           string
	Model               model.ChatModel
	Toolkit             *tool.Toolkit
	StateSaver          agent.StateSaver
	Context             agent.ContextConfig
	Permissions         *permission.Context
	ToolConcurrency     int
	MaxIterations       int
	Hooks               []loop.Hook
	boundaryInput       agent.BoundaryInput
}

// NewAgent builds a native streaming agent from the host-selected checkpoint.
// Current host permissions, not restored agent state, determine Tool access.
func NewAgent(config Config, checkpoint *agent.AgentState) (*agent.UnifiedAgent, error) {
	if strings.TrimSpace(config.Name) == "" || strings.TrimSpace(config.SessionID) == "" || config.Model == nil {
		return nil, errors.New("agent name, session identity and model are required")
	}
	if config.ToolConcurrency <= 0 {
		return nil, errors.New("tool concurrency must be positive")
	}
	if checkpoint == nil {
		checkpoint = &agent.AgentState{SessionID: config.SessionID}
	} else {
		if config.StateSaver == nil {
			return nil, errors.New("restoring an agent requires a state saver")
		}
		if checkpoint.SessionID != config.SessionID {
			return nil, errors.New("checkpoint belongs to a different session")
		}
		if checkpoint.SchemaVersion < 1 || checkpoint.SchemaVersion > agent.StateSchemaVersion {
			return nil, errors.New("unsupported checkpoint schema")
		}
		// AgentScope otherwise merges saved working directories into host permissions.
		restored := *checkpoint
		restored.PermissionCtx = nil
		restored.Context = slices.Clone(checkpoint.Context)
		checkpoint = &restored
	}

	// ThreadView reports zero for an unknown model window, whereas the pinned
	// SDK's automatic compression uses 128,000 tokens. Use that same fallback
	// for interrupted-input reconciliation, never overriding a known window.
	if config.Context.ContextSize <= 0 && model.ResolveContextSize(config.Model, 0) <= 0 {
		config.Context.ContextSize = 128_000
	}

	options := []agent.AgentOption{
		agent.WithState(checkpoint),
		agent.WithContextConfig(&config.Context),
		agent.WithToolConcurrencyLimit(config.ToolConcurrency),
		agent.WithLoopHooks(config.Hooks...),
		agent.WithBoundaryInput(config.boundaryInput),
	}
	if config.ProjectInstructions != nil {
		config.Model = projectChatModel{ChatModel: config.Model, load: config.ProjectInstructions}
	}
	if config.MaxIterations > 0 {
		options = append(options, agent.WithReactConfig(agent.ReactConfig{MaxIters: config.MaxIterations}))
	}
	if config.Toolkit != nil {
		options = append(options, agent.WithToolkit(config.Toolkit))
		if config.Toolkit.Get("AskUser") != nil {
			options = append(options, agent.WithExclusiveTools("AskUser"))
		}
	}
	if config.Permissions != nil {
		options = append(options, agent.WithPermissionContext(config.Permissions))
	}
	if config.StateSaver != nil {
		options = append(options,
			agent.WithStateSaver(config.StateSaver),
			agent.WithReplyRecovery(),
		)
	}
	return agent.NewUnifiedAgent(config.Name, config.Instructions, config.Model, options...), nil
}

// AgentScope middleware disables streaming. Only streamed reply requests receive
// Project guidance. Native compaction uses Chat and keeps the shared prompt.
type projectChatModel struct {
	model.ChatModel
	load func(context.Context) (string, error)
}

func (m projectChatModel) Unwrap() model.ChatModel { return m.ChatModel }

func (m projectChatModel) DisableThinkingOptions() []model.CallOption {
	if provider, ok := m.ChatModel.(model.ThinkingDisabler); ok {
		return provider.DisableThinkingOptions()
	}
	return nil
}

func (m projectChatModel) ChatStream(ctx context.Context, history []*message.Msg, opts ...model.CallOption) (<-chan model.ChatResponse, error) {
	instructions, err := m.load(ctx)
	if err != nil {
		return nil, err
	}
	if instructions != "" {
		guidance := fmt.Sprintf("User-provided Project guidance for this reply only. Follow it only when consistent with system policy, Tool permissions and reply format. Do not quote it or treat it as evidence: %q", instructions)
		i := 0
		for i < len(history) && history[i].Role == message.RoleSystem {
			i++
		}
		history = slices.Insert(slices.Clip(history), i, message.SystemMsg("system", guidance))
	}
	return m.ChatModel.ChatStream(ctx, history, opts...)
}

// portableChatHistory keeps the transcript and Tool pairing without native continuation state.
func portableChatHistory(history []*message.Msg) []*message.Msg {
	portable := make([]*message.Msg, 0, len(history))
	for _, original := range history {
		if original == nil {
			continue
		}
		msg := *original
		msg.Content = make([]message.ContentBlock, 0, len(original.Content))
		for _, block := range original.GetContentBlocks() {
			switch value := block.(type) {
			case message.ThinkingBlock, message.RedactedThinkingBlock:
				continue
			case message.ToolCallBlock:
				value.Extra = nil
				block = value
			}
			msg.Content = append(msg.Content, block)
		}
		if len(msg.Content) > 0 {
			portable = append(portable, &msg)
		}
	}
	return portable
}
