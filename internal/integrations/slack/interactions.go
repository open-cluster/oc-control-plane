package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/tool"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
)

const (
	askUserAction     = "opencluster_ask_user"
	cancelReplyAction = "opencluster_cancel_reply"
)

type QuestionTarget struct {
	Execution  uuid.UUID
	Occurrence uuid.UUID
	Channel    string
	Thread     string
	Message    string
}

type Interaction struct {
	Installation integrations.InstallationKey
	Author       string
	Trigger      string
	Cancel       bool
	Target       QuestionTarget
	values       map[string]map[string]inputValue
}

type inputValue struct {
	Selected   *optionValue  `json:"selected_option"`
	Selections []optionValue `json:"selected_options"`
	Text       string        `json:"value"`
}

type optionValue struct {
	Value string `json:"value"`
}

type questionView struct {
	Target       QuestionTarget
	Installation integrations.InstallationKey
}

func ParseInteraction(body []byte) (Interaction, error) {
	var result Interaction
	form, err := url.ParseQuery(string(body))
	if err != nil || len(form["payload"]) != 1 {
		return result, errors.New("invalid Slack interaction form")
	}
	var payload struct {
		Type       string `json:"type"`
		App        string `json:"api_app_id"`
		Trigger    string `json:"trigger_id"`
		Team       struct{ ID string }
		Enterprise struct{ ID string }
		User       struct{ ID string }
		Container  struct {
			Type    string
			Channel string `json:"channel_id"`
			Message string `json:"message_ts"`
		}
		Message struct {
			TS     string
			Thread string `json:"thread_ts"`
		}
		Actions []struct {
			ID    string `json:"action_id"`
			Value string
		}
		View struct {
			Callback string `json:"callback_id"`
			Metadata string `json:"private_metadata"`
			App      string `json:"app_id"`
			State    struct {
				Values map[string]map[string]inputValue
			}
		}
	}
	if err := json.Unmarshal([]byte(form.Get("payload")), &payload); err != nil {
		return result, errors.New("invalid Slack interaction payload")
	}
	result.Author = payload.User.ID
	if payload.Team.ID == "" || result.Author == "" {
		return result, errors.New("slack interaction has no installation or respondent")
	}
	switch payload.Type {
	case "block_actions":
		if payload.Container.Type != "message" || payload.Message.TS != payload.Container.Message || len(payload.Actions) != 1 {
			return result, errors.New("invalid Slack question action")
		}
		switch payload.Actions[0].ID {
		case askUserAction:
			if payload.Trigger == "" {
				return result, errors.New("slack question action requires a trigger")
			}
			result.Trigger = payload.Trigger
		case cancelReplyAction:
			result.Cancel = true
		default:
			return result, errors.New("unsupported Slack question action")
		}
		executionID, occurrenceID, _ := strings.Cut(payload.Actions[0].Value, "/")
		result.Target.Execution, _ = uuid.Parse(executionID)
		result.Target.Occurrence, _ = uuid.Parse(occurrenceID)
		result.Target.Channel, result.Target.Thread = payload.Container.Channel, payload.Message.Thread
		result.Target.Message = payload.Container.Message
		result.Installation = integrations.InstallationKey(providerInstallationKey(payload.App, payload.Enterprise.ID, payload.Team.ID))
	case "view_submission":
		// Some Slack submissions omit the App ID. The signed view carries the verified key from the button click.
		var opened questionView
		if payload.View.Callback != askUserAction || json.Unmarshal([]byte(payload.View.Metadata), &opened) != nil {
			return result, errors.New("invalid Slack question submission")
		}
		key := opened.Installation
		if !key.Complete() || (len(key) != 2 && len(key) != 3) || key[len(key)-1] != payload.Team.ID ||
			(payload.App != "" && payload.App != key[0]) || (payload.View.App != "" && payload.View.App != key[0]) ||
			(payload.Enterprise.ID != "" && (len(key) != 3 || payload.Enterprise.ID != key[1])) {
			return result, errors.New("slack view installation does not match the opened question")
		}
		result.Target, result.Installation = opened.Target, key
		result.values = payload.View.State.Values
	default:
		return result, errors.New("unsupported Slack interaction")
	}
	target := result.Target
	if !result.Installation.Complete() || target.Execution == uuid.Nil || target.Occurrence == uuid.Nil || target.Channel == "" ||
		target.Thread == "" || target.Message == "" || len(target.Channel)+len(target.Thread)+len(target.Message) > 256 {
		return result, errors.New("incomplete Slack question target")
	}
	return result, nil
}

func (i Interaction) Answers(questions []tool.AskUserQuestion) (tool.AskUserMetadata, error) {
	answer := tool.AskUserMetadata{Answers: make([]tool.AskUserAnswer, 0, len(questions))}
	for index, question := range questions {
		selected := i.values[fmt.Sprintf("question_%d", index)]["selected"]
		labels := make([]string, 0, len(selected.Selections)+1)
		choices := selected.Selections
		if selected.Selected != nil {
			if len(choices) != 0 {
				return answer, errors.New("mixed Slack selections")
			}
			choices = []optionValue{*selected.Selected}
		}
		for _, choice := range choices {
			option, err := strconv.Atoi(choice.Value)
			if err != nil || option < 0 || option >= len(question.Options) {
				return answer, errors.New("invalid Slack choice")
			}
			labels = append(labels, question.Options[option].Label)
		}
		answer.Answers = append(answer.Answers, tool.AskUserAnswer{
			Question: question.Question,
			Selected: labels,
			Other:    i.values[fmt.Sprintf("other_%d", index)]["other"].Text,
		})
	}
	return answer, nil
}

func (c *Client) OpenQuestion(ctx context.Context, token string, interaction Interaction, input execution.PendingInput) error {
	metadata, err := json.Marshal(questionView{Target: interaction.Target, Installation: interaction.Installation})
	if err != nil {
		return err
	}
	var blocks []block
	for index, question := range input.Questions {
		details := question.Question
		if question.Context != "" {
			details += "\n" + question.Context
		}
		options := make([]blockOption, 0, len(question.Options))
		for optionIndex, option := range question.Options {
			label := []rune(fmt.Sprintf("%d. %s", optionIndex+1, option.Label))
			if len(label) > 75 {
				label = append(label[:74:74], '…')
			}
			details += fmt.Sprintf("\n%d. %s — %s", optionIndex+1, option.Label, option.Description)
			if option.Preview != "" {
				details += "\n" + option.Preview
			}
			options = append(options, blockOption{Text: plainText(string(label)), Value: strconv.Itoa(optionIndex)})
		}
		blocks = appendTextBlocks(blocks, details)
		kind := "static_select"
		if question.MultiSelect {
			kind = "multi_static_select"
		}
		blocks = append(blocks,
			block{Type: "input", ID: fmt.Sprintf("question_%d", index), Label: plainText(question.Header), Optional: true,
				Element: &blockElement{Type: kind, Action: "selected", Options: options}},
			block{Type: "input", ID: fmt.Sprintf("other_%d", index), Label: plainText("Other answer"), Optional: true,
				Element: &blockElement{Type: "plain_text_input", Action: "other", MaxLength: 3000}})
	}
	view, err := json.Marshal(struct {
		Type     string      `json:"type"`
		Callback string      `json:"callback_id"`
		Metadata string      `json:"private_metadata"`
		Title    *textObject `json:"title"`
		Submit   *textObject `json:"submit"`
		Blocks   []block     `json:"blocks"`
	}{"modal", askUserAction, string(metadata), plainText("OpenCluster question"), plainText("Send answer"), blocks})
	if err != nil {
		return err
	}
	var result struct{}
	_, err = c.exchange(ctx, token, "views.open", nil, url.Values{"trigger_id": {interaction.Trigger}, "view": {string(view)}}, &result)
	return err
}

func plainText(s string) *textObject { return &textObject{Type: "plain_text", Text: s} }
