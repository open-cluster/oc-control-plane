package investigation

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/correlation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	observability "github.com/open-cluster/oc-control-plane/internal/telemetry"
)

const (
	readTimeout     = 15 * time.Second
	maxRequestBytes = 16 << 10
)

type Handlers struct {
	Resolve        func(*http.Request) (authz.Principal, error)
	Store          HTTPStore
	AgentAvailable bool
	Logger         *slog.Logger
	MaxPending     int
	StreamContext  context.Context
	WindowLead     time.Duration
}

type HTTPStore interface {
	CreateInvestigation(context.Context, authz.Principal, uuid.UUID,
		NewInvestigation, int) (Investigation, error)
	WebInvestigation(context.Context, uuid.UUID, uuid.UUID) (Investigation, error)
	InvestigationToolRuns(context.Context, uuid.UUID, uuid.UUID) ([]ToolRunRead, error)
	ToolRunObservation(context.Context, uuid.UUID, uuid.UUID) (ToolRunRead, ToolRunObservationOwner, error)
	QueryInvestigations(context.Context, authz.Principal, uuid.UUID, Query) (List, error)
	CancelInvestigation(context.Context, authz.Principal, uuid.UUID,
		uuid.UUID) (Investigation, error)
	TriggerIncident(context.Context, uuid.UUID, uuid.UUID) (Trigger, error)
	InvestigationExecutionSnapshot(context.Context, uuid.UUID, uuid.UUID) (execution.Snapshot, error)
}

func (h Handlers) Routes() []authz.Route {
	const base = "/api/v1"
	return []authz.Route{
		{
			Method:     http.MethodGet,
			Pattern:    base + "/investigations",
			Permission: authz.InvestigationRead,
			Handler:    http.HandlerFunc(h.list),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base + "/investigations",
			Permission: authz.InvestigationOpen,
			Handler:    http.HandlerFunc(h.open),
		},
		{
			Method:     http.MethodGet,
			Pattern:    base + "/investigations/{investigation}",
			Permission: authz.InvestigationRead,
			Handler:    http.HandlerFunc(h.read),
		},
		{
			Method:     http.MethodGet,
			Pattern:    base + "/tool-runs/{toolRun}/observation",
			Permission: authz.InvestigationObservationRead,
			Handler:    http.HandlerFunc(h.readObservation),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base + "/investigations/{investigation}/cancel",
			Permission: authz.InvestigationCancel,
			Handler:    http.HandlerFunc(h.cancel),
		},
		{
			Method:     http.MethodGet,
			Pattern:    base + "/investigations/{investigation}/events",
			Permission: authz.InvestigationRead,
			Handler:    http.HandlerFunc(h.streamEvents),
		},
	}
}

type openRequest struct {
	conversation.WindowInput
	IncidentID     uuid.UUID `json:"incidentId"`
	ConversationID uuid.UUID `json:"conversationId"`
	Question       string    `json:"question"`
}

func (h Handlers) open(writer http.ResponseWriter, request *http.Request) {
	principal := h.caller(request)
	organization := h.organization(request)
	var askedRequest openRequest
	if !h.decode(writer, request, &askedRequest) {
		return
	}

	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	now := time.Now().UTC()
	requestedWindow, err := askedRequest.Parse(now)
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
		return
	}
	question := strings.TrimSpace(askedRequest.Question)
	if (askedRequest.IncidentID == uuid.Nil) == (question == "") || len([]rune(question)) > 1024 {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give an incidentId or a question of at most 1024 characters"})
		return
	}
	key := strings.TrimSpace(request.Header.Get("Idempotency-Key"))
	if len(request.Header.Values("Idempotency-Key")) > 1 || len(key) > 128 ||
		(key == "" && (askedRequest.ConversationID != uuid.Nil || question != "" || requestedWindow != nil)) {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give an Idempotency-Key of at most 128 bytes"})
		return
	}
	wanted := NewInvestigation{
		IncidentID: askedRequest.IncidentID, ConversationID: askedRequest.ConversationID,
		Subject: question, RequestKey: key, ReplayOnly: !h.AgentAvailable,
		WindowFrom: now.Add(-conversation.QuestionWindow(h.WindowLead)), WindowUntil: now,
	}
	if key != "" {
		input, err := json.Marshal(struct {
			IncidentID, ConversationID uuid.UUID
			Question                   string
			Window                     *conversation.Window
		}{
			IncidentID: askedRequest.IncidentID, ConversationID: askedRequest.ConversationID,
			Question: question, Window: requestedWindow,
		})
		if err != nil {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: "invalid Investigation request"})
			return
		}
		wanted.RequestHash = sha256.Sum256(input)
	}
	if requestedWindow != nil {
		wanted.WindowFrom, wanted.WindowUntil = requestedWindow.From, requestedWindow.Until
	}
	if wanted.IncidentID != uuid.Nil {
		trigger, err := h.Store.TriggerIncident(ctx, organization, wanted.IncidentID)
		if err != nil {
			h.fail(writer, request, err)
			return
		}
		wanted.Subject = subjectOf(trigger)
		if requestedWindow == nil {
			window := windowOf(trigger, h.WindowLead)
			wanted.WindowFrom, wanted.WindowUntil = window.from, window.until
		}
	}
	opened, err := h.Store.CreateInvestigation(ctx, principal, organization, wanted, h.MaxPending)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	observability.LoggerFor(ctx, h.Logger, correlation.From(ctx)).InfoContext(ctx, "investigation opened",
		slog.String("org_id", organization.String()),
		slog.String("investigation_id", opened.ID.String()),
		slog.String("incident_id", opened.IncidentID.String()))

	location := "/api/v1/investigations/" + opened.ID.String()
	writer.Header().Set("Location", location)
	writeJSON(writer, http.StatusAccepted, struct {
		ID             uuid.UUID `json:"id"`
		ExecutionID    uuid.UUID `json:"executionId"`
		Status         string    `json:"status"`
		EventsURL      string    `json:"eventsUrl"`
		ConversationID uuid.UUID `json:"conversationId,omitzero"`
	}{
		ID:             opened.ID,
		ExecutionID:    opened.ExecutionID,
		Status:         opened.Status.PublicStatus(opened.Claimed),
		EventsURL:      location + "/events",
		ConversationID: opened.ConversationID,
	})
}

const maxSubjectLength = 512

func subjectOf(trigger Trigger) string {
	title := strings.TrimSpace(trigger.Title)
	if title == "" {
		return "an unnamed incident"
	}
	return conversation.TruncateText(title, maxSubjectLength)
}

type window struct {
	from  time.Time
	until time.Time
}

func windowOf(trigger Trigger, lead time.Duration) window {
	until := trigger.LastSeenAt
	if !trigger.Resolved {
		until = time.Now().UTC()
	}
	return window{from: trigger.FirstSeenAt.Add(-lead), until: until}
}

var listSpec = listing.Spec{
	DefaultSort: listing.Sort{Field: "createdAt", Descending: true},
	Searchable:  true,
	Filters:     []string{"incidentId", "status"},
}

func (h Handlers) list(writer http.ResponseWriter, request *http.Request) {
	principal := h.caller(request)
	organization := h.organization(request)
	parsed, err := listing.Parse(request.URL.Query(), listSpec)
	if err != nil {
		if listing.Refused(err) {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
			return
		}
		h.Logger.ErrorContext(request.Context(),
			"the investigations listing declares a query it cannot serve",
			slog.String("error", err.Error()))
		writeJSON(writer, http.StatusInternalServerError, errorView{Error: "request failed"})
		return
	}

	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	query := Query{Page: Page{Limit: parsed.Limit, After: parsed.Cursor}, Search: parsed.Search}
	switch parsed.Filter("status") {
	case "":
	case "queued":
		query.Status = StatusRunning
	case "running":
		query.Status = StatusRunning
		query.Started = true
	case "concluded":
		query.Status = StatusConcluded
	case "failed":
		query.Status = StatusFailed
	case "cancelled":
		query.Status = StatusCancelled
	default:
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "unknown investigation status"})
		return
	}
	if raw := parsed.Filter("incidentId"); raw != "" {
		incident, parseErr := uuid.Parse(raw)
		if parseErr != nil {
			writeJSON(writer, http.StatusBadRequest, errorView{
				Error: "incidentId is not an identifier"})
			return
		}
		query.IncidentID = incident
	}

	listed, err := h.Store.QueryInvestigations(ctx, principal, organization, query)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listing.NewPage(listed.Investigations, listed.Next, nil))
}

func (h Handlers) read(writer http.ResponseWriter, request *http.Request) {
	_ = h.caller(request)
	organization, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	found, err := h.Store.WebInvestigation(ctx, organization, id)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	runs, err := h.Store.InvestigationToolRuns(ctx, organization, id)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, detailViewOf(found, runs))
}

func (h Handlers) cancel(writer http.ResponseWriter, request *http.Request) {
	principal := h.caller(request)
	organization, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	ctx, done := context.WithTimeout(request.Context(), readTimeout)
	defer done()
	if _, err := h.Store.CancelInvestigation(ctx, principal, organization, id); err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (h Handlers) readObservation(writer http.ResponseWriter, request *http.Request) {
	id, err := uuid.Parse(request.PathValue("toolRun"))
	if err != nil || id == uuid.Nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a valid Tool Run UUID"})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	run, owner, err := h.Store.ToolRunObservation(ctx, h.organization(request), id)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	if expected := request.URL.Query().Get("executionId"); expected != "" && expected != owner.ExecutionID.String() {
		h.fail(writer, request, ErrUnknown)
		return
	}
	writeJSON(writer, http.StatusOK, observationView{
		runView:         runViewOf(run),
		InvestigationID: owner.InvestigationID,
		ConversationID:  owner.ConversationID,
		ExecutionID:     owner.ExecutionID,
		ObservationText: run.ObservationText,
		IntegrationName: run.IntegrationName,
		IntegrationType: run.IntegrationType,
	})
}

func (h Handlers) caller(request *http.Request) authz.Principal {
	return authz.MustPrincipal(request.Context())
}

func (h Handlers) organization(request *http.Request) uuid.UUID {
	return authz.MustPrincipal(request.Context()).Organization()
}

func (h Handlers) addressed(
	writer http.ResponseWriter, request *http.Request,
) (uuid.UUID, uuid.UUID, bool) {
	organization := h.organization(request)
	id, err := uuid.Parse(request.PathValue("investigation"))
	if err != nil {
		writeJSON(writer, http.StatusBadRequest,
			errorView{Error: "investigation is not an identity"})
		return uuid.UUID{}, uuid.UUID{}, false
	}
	return organization, id, true
}

func (h Handlers) decode(
	writer http.ResponseWriter, request *http.Request, into any,
) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		writeJSON(writer, http.StatusBadRequest,
			errorView{Error: "the request body is not what this operation accepts"})
		return false
	}
	return true
}

func (h Handlers) fail(writer http.ResponseWriter, request *http.Request, err error) {
	logger := observability.LoggerFor(request.Context(), h.Logger, correlation.From(request.Context())).With(
		slog.String("org_id", authz.MustPrincipal(request.Context()).Organization().String()),
		slog.String("method", request.Method))
	if id, parseErr := uuid.Parse(request.PathValue("investigation")); parseErr == nil {
		logger = logger.With(slog.String("investigation_id", id.String()))
	}
	switch {
	case errors.Is(err, authz.ErrNotAMember):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "organization not found"})
	case errors.Is(err, ErrUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "investigation not found"})
	case errors.Is(err, ErrIncidentUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "incident not found"})
	case errors.Is(err, conversation.ErrUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "conversation not found"})
	case errors.Is(err, ErrRequestConflict):
		writeJSON(writer, http.StatusConflict, errorView{Error: ErrRequestConflict.Error()})
	case errors.Is(err, ErrAgentUnavailable):
		writeJSON(writer, http.StatusServiceUnavailable, errorView{Error: ErrAgentUnavailable.Error()})
	case errors.Is(err, ErrQueueFull):
		writeJSON(writer, http.StatusTooManyRequests, errorView{
			Error: "this Organization has reached its pending Investigation limit; wait for work to start and try again"})
	case errors.Is(err, ErrAlreadyEnded):
		writeJSON(writer, http.StatusConflict, errorView{Error: "investigation has already ended"})
	case errors.Is(err, ErrConversationBusy):
		writeJSON(writer, http.StatusConflict, errorView{Error: ErrConversationBusy.Error()})
	case errors.Is(err, ErrBadCursor):
		writeJSON(writer, http.StatusBadRequest, errorView{Error: ErrBadCursor.Error()})
	case errors.Is(err, audit.ErrWriteFailed):
		logger.ErrorContext(request.Context(), "mutation did not commit because audit recording failed",
			slog.String("resource", "investigation"),
			slog.String("error", "audit record could not be written"))
		writeJSON(writer, http.StatusServiceUnavailable, errorView{
			Error: "the change was refused because it could not be recorded"})
	default:
		logger.ErrorContext(request.Context(), "investigation request failed",
			slog.String("resource", "investigation"),
			slog.String("error", "storage operation failed"))
		writeJSON(writer, http.StatusInternalServerError, errorView{Error: "request failed"})
	}
}

type errorView struct {
	Error string `json:"error"`
}

func writeJSON(writer http.ResponseWriter, code int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.WriteHeader(code)
	_ = json.NewEncoder(writer).Encode(body)
}
