package webhooks

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/correlation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
)

func (h *receiver) handleSlackInteraction(writer http.ResponseWriter, parent context.Context, body []byte, began time.Time) {
	if h.Slack.InteractionClient == nil {
		writeStatus(writer, http.StatusNotFound, "Slack Interactivity is disabled")
		return
	}
	ctx, cancel := context.WithDeadline(parent, began.Add(2500*time.Millisecond))
	defer cancel()
	interaction, err := slack.ParseInteraction(body)
	if err != nil {
		writeStatus(writer, http.StatusOK, "ignored")
		return
	}
	integration, installation, err := h.Database.IntegrationByInstallation(ctx, "slack", interaction.Installation)
	if errors.Is(err, integrations.ErrUnknown) || integration.Disconnected {
		writeStatus(writer, http.StatusOK, "ignored")
		return
	}
	if err != nil {
		writeStatus(writer, http.StatusServiceUnavailable, "could not resolve Slack installation")
		return
	}
	org, err := uuid.Parse(integration.OrgID)
	if err != nil || org == uuid.Nil {
		writeStatus(writer, http.StatusServiceUnavailable, "could not resolve Slack installation")
		return
	}
	question, credential, err := h.Database.SlackQuestion(ctx, org, integration.ID, installation, interaction, correlation.From(ctx))
	switch {
	case errors.Is(err, conversation.ErrInvalidInputAnswer):
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"response_action": "errors",
			"errors":          map[string]string{"question_0": "Provide a valid selection or an answer for each question."},
		})
		return
	case errors.Is(err, conversation.ErrUnknown), errors.Is(err, conversation.ErrInputConflict),
		errors.Is(err, integrations.ErrDisconnected), errors.Is(err, integrations.ErrUnknown):
		writer.WriteHeader(http.StatusOK)
		return
	case err != nil:
		writeStatus(writer, http.StatusServiceUnavailable, "could not record Slack input")
		return
	}
	if interaction.Trigger == "" {
		select {
		case h.Slack.WakeExecution <- struct{}{}:
		default:
		}
		writer.WriteHeader(http.StatusOK)
		return
	}
	if err := h.Database.RecordCredentialUnseal(ctx, org, integration.ID, "slack question"); err != nil {
		writeStatus(writer, http.StatusServiceUnavailable, "could not open Slack question")
		return
	}
	token, err := h.Slack.Sealer.Open(credential, integrations.CredentialBinding(integration.ID))
	if err != nil || h.Slack.InteractionClient.OpenQuestion(ctx, token, interaction, question) != nil {
		writeStatus(writer, http.StatusServiceUnavailable, "could not open Slack question")
		return
	}
	writer.WriteHeader(http.StatusOK)
}
