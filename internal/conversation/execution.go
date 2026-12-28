package conversation

import (
	"context"
	"net/http"
	"strings"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/tool"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/api/sse"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/execution"
)

func (h Handlers) readExecution(writer http.ResponseWriter, request *http.Request) {
	principal, org, conversationID, executionID, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	snapshot, err := h.Store.ChatExecutionSnapshot(ctx, principal, org, conversationID, executionID)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	snapshot, _ = h.Live.Apply(org, snapshot)
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusOK, snapshot.ForReader(request.Header.Get("X-OpenCluster-Presentation")))
}

func (h Handlers) streamExecution(writer http.ResponseWriter, request *http.Request) {
	principal, org, conversationID, executionID, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	sse.Stream(writer, request, h.StreamContext, h.Resolve, authz.ConversationRead, true, h.Live,
		func(ctx context.Context) (execution.Snapshot, error) {
			return h.Store.ChatExecutionSnapshot(ctx, principal, org, conversationID, executionID)
		}, h.fail)
}

func (h Handlers) cancelExecution(writer http.ResponseWriter, request *http.Request) {
	principal, org, conversationID, executionID, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	snapshot, err := h.Store.CancelChatExecution(ctx, principal, org, conversationID, executionID)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusOK, struct {
		Status execution.Status `json:"status"`
	}{Status: snapshot.Status})
}

func (h Handlers) executionAddress(writer http.ResponseWriter, request *http.Request) (authz.Principal, uuid.UUID, uuid.UUID, uuid.UUID, bool) {
	principal, org, conversationID, ok := h.addressed(writer, request)
	if !ok {
		return principal, org, conversationID, uuid.Nil, false
	}
	executionID, err := uuid.Parse(request.PathValue("execution"))
	if err != nil || executionID == uuid.Nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "execution is not an identity"})
		return principal, org, conversationID, executionID, false
	}
	return principal, org, conversationID, executionID, true
}

func (h Handlers) answerExecutionInput(writer http.ResponseWriter, request *http.Request) {
	principal, org, conversationID, executionID, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	var input struct {
		OccurrenceID uuid.UUID            `json:"occurrenceId"`
		Answers      []tool.AskUserAnswer `json:"answers"`
	}
	if !h.decode(writer, request, &input) {
		return
	}
	if input.OccurrenceID == uuid.Nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a valid occurrenceId"})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	if err := h.Store.AnswerChatInput(ctx, principal, org, conversationID, executionID,
		input.OccurrenceID, tool.AskUserMetadata{Answers: input.Answers}); err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusAccepted)
}

func (h Handlers) steerExecution(writer http.ResponseWriter, request *http.Request) {
	principal, org, chat, execution, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	var input messageInput
	if !h.decode(writer, request, &input) {
		return
	}
	text := strings.TrimSpace(input.Text)
	if input.ClientMessageID == uuid.Nil || (text == "" && len(input.AttachmentIDs) == 0) || strings.ContainsRune(text, 0) {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a clientMessageId and a message"})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	content := NewMessage{Text: text, AttachmentIDs: input.AttachmentIDs}
	message, err := h.Store.SteerChatExecution(ctx, principal, org, chat, execution, input.ClientMessageID, content)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusAccepted, struct {
		Sequence       int64  `json:"sequence"`
		SteeringStatus string `json:"steeringStatus"`
	}{Sequence: message.Sequence, SteeringStatus: message.SteeringStatus})
}
