package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/attachment"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/correlation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/project"
	observability "github.com/open-cluster/oc-control-plane/internal/telemetry"
)

const (
	readTimeout     = 15 * time.Second
	maxRequestBytes = 32 * 1024
)

type Handlers struct {
	Store          Store
	Logger         *slog.Logger
	AgentAvailable bool
	Resolve        func(*http.Request) (authz.Principal, error)
	StreamContext  context.Context
	Live           *execution.Live
}

func (h Handlers) Routes() []authz.Route {
	const base = "/api/v1/conversations"
	const execution = base + "/{conversation}/executions/{execution}"
	return []authz.Route{
		{Method: http.MethodPatch, Pattern: base + "/{conversation}/preferences", Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.preferences)},
		{
			Method:     http.MethodGet,
			Pattern:    base,
			Permission: authz.ConversationRead,
			Handler:    http.HandlerFunc(h.list),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base,
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.open),
		},
		{
			Method:     http.MethodGet,
			Pattern:    base + "/{conversation}",
			Permission: authz.ConversationRead,
			Handler:    http.HandlerFunc(h.read),
		},
		{
			Method:     http.MethodPatch,
			Pattern:    base + "/{conversation}",
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.update),
		},
		{
			Method:     http.MethodDelete,
			Pattern:    base + "/{conversation}",
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.remove),
		},
		{
			Method:     http.MethodGet,
			Pattern:    base + "/{conversation}/messages",
			Permission: authz.ConversationRead,
			Handler:    http.HandlerFunc(h.messages),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base + "/{conversation}/messages",
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.say),
		},
		{
			Method:     http.MethodGet,
			Pattern:    execution + "/tool-runs",
			Permission: authz.ConversationRead,
			Handler:    http.HandlerFunc(h.executionToolRuns),
		},
		{
			Method:     http.MethodGet,
			Pattern:    execution,
			Permission: authz.ConversationRead,
			Handler:    http.HandlerFunc(h.readExecution),
		},
		{
			Method:     http.MethodGet,
			Pattern:    execution + "/events",
			Permission: authz.ConversationRead,
			Handler:    http.HandlerFunc(h.streamExecution),
		},
		{
			Method:     http.MethodPost,
			Pattern:    execution + "/cancel",
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.cancelExecution),
		},
		{
			Method:     http.MethodPost,
			Pattern:    execution + "/steer",
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.steerExecution),
		},
		{
			Method:     http.MethodPost,
			Pattern:    execution + "/input",
			Permission: authz.ConversationWrite,
			Handler:    http.HandlerFunc(h.answerExecutionInput),
		},
	}
}

type openRequest struct {
	ProjectID  uuid.UUID `json:"projectId"`
	IncidentID string    `json:"incidentId"`
	Title      string    `json:"title"`
}

func (h Handlers) open(writer http.ResponseWriter, request *http.Request) {

	principal, organization := h.caller(request)
	var asked openRequest
	if !h.decode(writer, request, &asked) {
		return
	}
	incidentID := uuid.Nil
	if trimmed := strings.TrimSpace(asked.IncidentID); trimmed != "" {
		parsed, err := uuid.Parse(trimmed)
		if err != nil {
			writeJSON(writer, http.StatusBadRequest,
				errorView{Error: "incidentId is not an identity"})
			return
		}
		incidentID = parsed
	}

	title := strings.TrimSpace(asked.Title)
	if len([]rune(title)) > MaxTitleLength {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "the title must be at most 512 characters"})
		return
	}

	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	openedConversation, err := h.Store.OpenConversation(ctx, principal, organization, NewConversation{
		IncidentID: incidentID,
		Source:     SourceWeb,
		ProjectID:  asked.ProjectID,
		Title:      title,
		CreatedBy:  principal.UserID().String(),
	})
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	observability.LoggerFor(ctx, h.Logger, correlation.From(ctx)).InfoContext(ctx, "conversation opened",
		slog.String("org_id", organization.String()),
		slog.String("conversation_id", openedConversation.ID.String()))

	writeJSON(writer, http.StatusCreated, conversationViewOf(openedConversation))
}

type sayRequest struct {
	WindowInput
	messageInput
}

type messageInput struct {
	AttachmentIDs   []uuid.UUID `json:"attachmentIds"`
	ClientMessageID uuid.UUID   `json:"clientMessageId"`
	Text            string      `json:"text"`
}

func (h Handlers) say(writer http.ResponseWriter, request *http.Request) {
	principal, organization, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	var asked sayRequest
	if !h.decode(writer, request, &asked) {
		return
	}
	window, err := asked.Parse(time.Now())
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
		return
	}
	text := strings.TrimSpace(asked.Text)
	switch {
	case asked.ClientMessageID == uuid.Nil:
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a clientMessageId"})
		return
	case text == "" && len(asked.AttachmentIDs) == 0:
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a message"})
		return
	case strings.ContainsRune(text, 0):
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "the message must not contain NUL characters"})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	format := request.Header.Get("X-OpenCluster-Presentation")
	if format != execution.OpenUIFormat {
		format = ""
	}
	accepted, err := h.Store.AdmitConversationMessage(ctx, principal, organization, id, asked.ClientMessageID, NewMessage{
		Text:          text,
		ReplyFormat:   format,
		AttachmentIDs: asked.AttachmentIDs,
		Window:        window,
	}, !h.AgentAvailable)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	executionURL := "/api/v1/conversations/" + id.String() + "/executions/" + accepted.ExecutionID.String()
	writer.Header().Set("Location", executionURL)
	writeJSON(writer, http.StatusAccepted, messageAcceptedView{
		Sequence:    accepted.Message.Sequence,
		ExecutionID: accepted.ExecutionID,
		Status:      accepted.Status,
		EventsURL:   executionURL + "/events",
	})
}

var listSpec = listing.Spec{
	Searchable:  true,
	Sortable:    []string{"lastActivityAt"},
	DefaultSort: listing.Sort{Field: "lastActivityAt", Descending: true},
	Filters:     []string{"incidentId", "projectId", "pinned", "archived"},
}

func (h Handlers) list(writer http.ResponseWriter, request *http.Request) {
	principal, organization := h.caller(request)
	parsed, err := listing.Parse(request.URL.Query(), listSpec)
	if err != nil {
		if listing.Refused(err) {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
			return
		}
		h.Logger.ErrorContext(request.Context(),
			"the conversations listing declares a query it cannot serve",
			slog.String("error", err.Error()))
		writeJSON(writer, http.StatusInternalServerError, errorView{Error: "request failed"})
		return
	}

	page := Page{
		Limit:      parsed.Limit,
		After:      parsed.Cursor,
		Search:     parsed.Search,
		Sort:       parsed.Sort.Field,
		Descending: parsed.Sort.Descending,
	}
	for _, key := range []string{"pinned", "archived"} {
		value := parsed.Filter(key)
		if value == "" {
			continue
		}
		if value != "true" && value != "false" {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: key + " must be true or false"})
			return
		}
		enabled := value == "true"
		if key == "pinned" {
			page.Pinned = &enabled
		} else {
			page.Archived = enabled
		}
	}
	if value := parsed.Filter("projectId"); value != "" {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: "invalid projectId"})
			return
		}
		page.ProjectID = id
	}
	if incident := parsed.Filter("incidentId"); incident != "" {
		id, parseErr := uuid.Parse(incident)
		if parseErr != nil {
			writeJSON(writer, http.StatusBadRequest,
				errorView{Error: "incidentId is not an identity"})
			return
		}
		page.Incident = id
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	listed, err := h.Store.QueryConversations(ctx, principal, organization, page)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	views := make([]conversationView, 0, len(listed.Conversations))
	for _, found := range listed.Conversations {
		views = append(views, conversationViewOf(found))
	}
	writeJSON(writer, http.StatusOK, listing.NewPage(views, listed.Next, nil))
}

func (h Handlers) read(writer http.ResponseWriter, request *http.Request) {
	principal, organization, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	found, err := h.Store.ConversationDetail(ctx, principal, organization, id)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, conversationViewOf(found))
}

func (h Handlers) remove(writer http.ResponseWriter, request *http.Request) {
	principal, org, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	if err := h.Store.DeleteConversation(ctx, principal, org, id); err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (h Handlers) caller(request *http.Request) (authz.Principal, uuid.UUID) {
	principal := authz.MustPrincipal(request.Context())
	return principal, principal.Organization()
}

func (h Handlers) addressed(writer http.ResponseWriter, request *http.Request,
) (authz.Principal, uuid.UUID, uuid.UUID, bool) {

	principal, organization := h.caller(request)
	id, err := uuid.Parse(request.PathValue("conversation"))
	if err != nil {
		writeJSON(writer, http.StatusBadRequest,
			errorView{
				Error: "conversation is not an identity",
			})
		return authz.Principal{}, uuid.UUID{}, uuid.UUID{}, false
	}
	return principal, organization, id, true
}

func (h Handlers) decode(
	writer http.ResponseWriter, request *http.Request, into any,
) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(into)
	if err == nil {
		// Consume the entire bounded body and accept exactly one JSON value.
		err = decoder.Decode(new(json.RawMessage))
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeJSON(writer, http.StatusBadRequest,
			errorView{Error: fmt.Sprintf("the request body exceeds %d bytes", maxRequestBytes)})
		return false
	}
	writeJSON(writer, http.StatusBadRequest,
		errorView{Error: "the request body is not what this operation accepts"})
	return false
}

func (h Handlers) fail(writer http.ResponseWriter, request *http.Request, err error) {
	logger := observability.LoggerFor(request.Context(), h.Logger, correlation.From(request.Context())).With(
		slog.String("org_id", authz.MustPrincipal(request.Context()).Organization().String()),
		slog.String("method", request.Method))
	if id, parseErr := uuid.Parse(request.PathValue("conversation")); parseErr == nil {
		logger = logger.With(slog.String("conversation_id", id.String()))
	}
	switch {
	case errors.Is(err, ErrInvalidWindow), errors.Is(err, ErrInvalidInputAnswer):
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
	case errors.Is(err, authz.ErrNotAMember):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "organization not found"})
	case errors.Is(err, project.ErrUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "project not found"})
	case errors.Is(err, ErrUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "conversation not found"})
	case errors.Is(err, ErrIncidentUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "incident not found"})
	case errors.Is(err, attachment.ErrUnavailable), errors.Is(err, attachment.ErrTooLarge):
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
	case errors.Is(err, ErrClientMessageConflict), errors.Is(err, ErrInputConflict), errors.Is(err, ErrSteeringConflict):
		writeJSON(writer, http.StatusConflict, errorView{Error: err.Error()})
	case errors.Is(err, ErrChatUnavailable):
		writeJSON(writer, http.StatusServiceUnavailable, errorView{Error: err.Error()})
	case errors.Is(err, ErrQueueFull):
		writeJSON(writer, http.StatusTooManyRequests, errorView{
			Error: "this Organization already has its limit of Messages waiting"})
	case errors.Is(err, ErrBadCursor):
		writeJSON(writer, http.StatusBadRequest, errorView{Error: ErrBadCursor.Error()})
	case errors.Is(err, audit.ErrWriteFailed):
		logger.ErrorContext(request.Context(), "mutation did not commit because audit recording failed",
			slog.String("resource", "conversation"),
			slog.String("error", "audit record could not be written"))
		writeJSON(writer, http.StatusServiceUnavailable, errorView{
			Error: "the change was refused because it could not be recorded"})
	default:
		logger.ErrorContext(request.Context(), "conversation request failed",
			slog.String("resource", "conversation"),
			slog.String("error", "storage operation failed"))
		writeJSON(writer, http.StatusInternalServerError, errorView{Error: "request failed"})
	}
}
