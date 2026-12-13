package conversation

import (
	"context"
	"net/http"
	"strings"
	"unicode/utf8"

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
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusOK, snapshot)
}

func (h Handlers) streamExecution(writer http.ResponseWriter, request *http.Request) {
	principal, org, conversationID, executionID, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	wake, stop := h.Store.WatchChatSnapshot(org, executionID)
	defer stop()
	sse.Stream(writer, request, h.StreamContext, h.Resolve, authz.ConversationRead, wake,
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
	writeJSON(writer, http.StatusOK, snapshot)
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
	var input struct {
		ClientMessageID uuid.UUID `json:"clientMessageId"`
		Text            string    `json:"text"`
	}
	if !h.decode(writer, request, &input) {
		return
	}
	text := strings.TrimSpace(input.Text)
	if input.ClientMessageID == uuid.Nil || text == "" || strings.ContainsRune(text, 0) || utf8.RuneCountInString(text) > MaxMessageTextLength {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a clientMessageId and a message of up to 8192 characters"})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	message, err := h.Store.SteerChatExecution(ctx, principal, org, chat, execution, input.ClientMessageID, text)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusAccepted, messageViewOf(message))
}
