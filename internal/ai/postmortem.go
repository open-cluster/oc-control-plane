package ai

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"strings"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/postmortem"
)

//go:embed postmortem.schema.json
var postmortemDraftSchema json.RawMessage

const (
	maxPostmortemPromptBytes = 32 * 1024
	maxPostmortemOutputBytes = 16 * 1024
)

type postmortemSnapshot struct {
	FirstSeenAt time.Time               `json:"firstSeenAt"`
	ResolvedAt  time.Time               `json:"resolvedAt"`
	Alerts      []postmortem.AlertEvent `json:"alerts"`
	Testimony   []postmortem.Message    `json:"testimony"`
	ProvidedBy  string                  `json:"humanInputAuthor"`
	Facts       postmortem.Postmortem   `json:"approvedFacts"`
}

type postmortemNarrative struct {
	ExecutiveSummary    string                      `json:"executiveSummary"`
	OpenQuestions       []string                    `json:"openQuestions"`
}

// PostmortemDraft uses the configured model and the provider's existing request policy.
func PostmortemDraft(chat model.ChatModel, modelSecret string) postmortem.DraftGenerator {
	if chat == nil {
		return nil
	}
	secrets := modelSecretForms(modelSecret)
	return func(ctx context.Context, input postmortem.GenerationInput, author string) (postmortem.Postmortem, error) {
		draft := postmortem.DraftFrom(input)
		snapshot := postmortemSnapshot{
			FirstSeenAt: input.FirstSeenAt,
			ResolvedAt:  input.ResolvedAt,
			Alerts:      input.AlertEvents,
			Testimony:   input.Messages,
			ProvidedBy:  author,
			Facts:       draft,
		}
		encoded, err := json.Marshal(snapshot)
		if err != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		if len(encoded) > maxPostmortemPromptBytes {
			return postmortem.Postmortem{}, postmortem.ErrSnapshotTooLarge
		}
		safe := redactModelSecret(string(encoded), secrets)
		if len(safe) > maxPostmortemPromptBytes || json.Unmarshal([]byte(safe), &snapshot) != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		prompt := []*message.Msg{
			message.NewMsg("system", message.RoleSystem, PostmortemInstructions),
			message.NewMsg("operator", message.RoleUser, safe),
		}
		response, err := model.GenerateStructuredOutput(ctx, chat, prompt, postmortemDraftSchema)
		if err != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		return applyPostmortemNarrative(snapshot.Facts, response, secrets)
	}
}

func applyPostmortemNarrative(
	draft postmortem.Postmortem, response json.RawMessage, secrets []string,
) (postmortem.Postmortem, error) {
	if len(response) > maxPostmortemOutputBytes {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	decoder := json.NewDecoder(bytes.NewReader([]byte(redactModelSecret(string(response), secrets))))
	decoder.DisallowUnknownFields()
	var narrative postmortemNarrative
	if err := decoder.Decode(&narrative); err != nil {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	summary := strings.TrimSpace(narrative.ExecutiveSummary)
	if summary == "" || len(summary) > 2048 ||
		draft.ExecutiveSummary == postmortem.NeedsHumanInput && summary != draft.ExecutiveSummary ||
		narrative.OpenQuestions == nil || len(narrative.OpenQuestions) > 8 {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	draft.ExecutiveSummary = summary
	for _, question := range narrative.OpenQuestions {
		question = strings.TrimSpace(question)
		if len(question) < 2 || len(question) > 512 || !strings.HasSuffix(question, "?") {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		if !containsQuestion(draft.OpenQuestions, question) {
			draft.OpenQuestions = append(draft.OpenQuestions, question)
		}
	}
	return draft, nil
}

func containsQuestion(questions []string, question string) bool {
	for _, existing := range questions {
		if existing == question {
			return true
		}
	}
	return false
}
