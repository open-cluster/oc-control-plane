package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/identity"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/incident"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres"
	"github.com/open-cluster/oc-control-plane/internal/store/s3"
)

const readTimeout = 15 * time.Second

type Handlers struct {
	Objects                  *s3.Store
	Database                 *storage.Database
	Logger                   *slog.Logger
	Identity                 identity.Handlers
	Catalog                  integrations.Catalog
	WebhookTypes             map[integrations.Provider]bool
	AgentAvailable           bool
	PostmortemAvailable      bool
	StreamContext            context.Context
	Live                     *execution.Live
	InvestigationWindowLead  time.Duration
	Sealer                   seal.Sealer
	Origin                   string
	MaxPendingInvestigations int
	PublicURL                string
}

func (h Handlers) Router() (http.Handler, error) {
	guard := authz.Guard{
		Resolve: h.Identity.Resolve,
		Record:  h.recordRefusal,
		Origin:  h.Origin,
		Logger:  h.Logger,
	}

	router, err := authz.Router(h.Routes(), guard)
	if err != nil {
		return nil, err
	}

	return router, nil
}

func (h Handlers) Routes() []authz.Route {
	const relays = "/api/v1/relays"

	routes := []authz.Route{
		{Method: http.MethodPost, Pattern: "/api/v1/attachments", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.uploadAttachment)},
		{Method: http.MethodDelete, Pattern: "/api/v1/attachments/{attachmentId}", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.removeAttachment)},
		{
			Method:     http.MethodGet,
			Pattern:    relays,
			Permission: authz.RelayRead,
			Handler:    http.HandlerFunc(h.listRelays),
		},
		{
			Method:     http.MethodGet,
			Pattern:    relays + "/summary",
			Permission: authz.RelayRead,
			Handler:    http.HandlerFunc(h.relaySummary),
		},
		{
			Method:     http.MethodGet,
			Pattern:    relays + "/{registration}/integrations",
			Permission: authz.RelayRead,
			Handler:    http.HandlerFunc(h.relayIntegrations),
		},
		{
			Method:     http.MethodGet,
			Pattern:    relays + "/{registration}/failures",
			Permission: authz.RelayRead,
			Handler:    http.HandlerFunc(h.relayFailures),
		},
		{
			Method:     http.MethodPost,
			Pattern:    relays + "/{registration}/clear-conflict",
			Permission: authz.RelayConflictClear,
			Handler:    http.HandlerFunc(h.clearConflict),
		},
		{
			Method:     http.MethodPost,
			Pattern:    relays + "/bootstrap-tokens",
			Permission: authz.RelayBootstrapIssue,
			Handler:    http.HandlerFunc(h.issueBootstrapToken),
		},
	}

	routes = append(routes, h.Identity.Routes()...)
	routes = append(routes, integrations.Handlers{
		Store:        h.Database,
		Catalog:      h.Catalog,
		WebhookTypes: h.WebhookTypes,
		Logger:       h.Logger,
		Sealer:       h.Sealer,
		PublicURL:    h.PublicURL,
	}.Routes()...)
	routes = append(routes, incident.Handlers{
		Store:  h.Database,
		Logger: h.Logger,
	}.Routes()...)
	routes = append(routes, postmortem.Handlers{
		Store:               h.Database,
		GenerationAvailable: h.PostmortemAvailable,
		Logger:              h.Logger,
	}.Routes()...)
	routes = append(routes, investigation.Handlers{
		Resolve:        h.Identity.Resolve,
		Store:          h.Database,
		AgentAvailable: h.AgentAvailable,
		StreamContext:  h.StreamContext,
		Logger:         h.Logger,
		WindowLead:     h.InvestigationWindowLead,
		MaxPending:     h.MaxPendingInvestigations,
	}.Routes()...)
	routes = append(routes, conversation.Handlers{
		Live:           h.Live,
		Resolve:        h.Identity.Resolve,
		StreamContext:  h.StreamContext,
		Store:          h.Database,
		Logger:         h.Logger,
		AgentAvailable: h.AgentAvailable,
	}.Routes()...)
	return routes
}

func (h Handlers) recordRefusal(
	ctx context.Context, organization uuid.UUID, event audit.Event,
) {
	if err := h.Database.RecordEvent(ctx, organization, event); err != nil {
		h.Logger.ErrorContext(ctx, "an authorization refusal could not be recorded",
			slog.String("organization", organization.String()),
			slog.String("error", err.Error()))
	}
}

func (h Handlers) fail(writer http.ResponseWriter, request *http.Request, err error) {
	switch {
	case errors.Is(err, storage.ErrNotAMember), errors.Is(err, storage.ErrUnknownOrganization):
		// Match authorization refusals so callers cannot probe whether another Organization exists.
		writeJSON(writer, http.StatusNotFound, errorView{Error: "organization not found"})
	case errors.Is(err, storage.ErrBadCursor), errors.Is(err, integrations.ErrBadCursor):
		writeJSON(writer, http.StatusBadRequest,
			errorView{Error: "after is not a page position from a previous response"})
	case errors.Is(err, storage.ErrAuditFailed):
		h.Logger.ErrorContext(request.Context(), "an operation was rolled back unrecorded",
			slog.String("path", request.URL.Path),
			slog.String("error", err.Error()))
		writeJSON(writer, http.StatusServiceUnavailable, errorView{
			Error: "the change was refused because it could not be recorded"})
	default:
		h.Logger.ErrorContext(request.Context(), "API request failed",
			slog.String("path", request.URL.Path),
			slog.String("error", err.Error()))
		writeJSON(writer, http.StatusInternalServerError, errorView{Error: "request failed"})
	}
}

func (h Handlers) clearConflict(writer http.ResponseWriter, request *http.Request) {
	principal := h.caller(request)
	organization, registration, ok := h.relay(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	withdrawal, err := h.Database.ClearSessionConflict(
		ctx, principal, organization, registration)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	switch withdrawal {
	case storage.WithdrawalRelayUnknown:
		writeJSON(writer, http.StatusNotFound, errorView{Error: "relay not found"})
		return
	case storage.WithdrawalNothingMarked:
		writer.WriteHeader(http.StatusNoContent)
		return
	}
	h.Logger.WarnContext(ctx, "session conflict cleared by an operator",
		slog.String("organization", organization.String()),
		slog.String("registration_id", registration.String()),
		slog.String("actor", principal.UserID().String()),
		slog.String("caller", h.callerName(request)))

	writer.WriteHeader(http.StatusNoContent)
}

func (h Handlers) caller(request *http.Request) authz.Principal {
	return authz.MustPrincipal(request.Context())
}

func (h Handlers) callerName(request *http.Request) string {
	principal := authz.MustPrincipal(request.Context())
	return principal.DisplayName() + " (" + request.RemoteAddr + ")"
}

func (h Handlers) organization(request *http.Request) uuid.UUID {
	return authz.MustPrincipal(request.Context()).Organization()
}

func (h Handlers) relay(
	writer http.ResponseWriter, request *http.Request,
) (uuid.UUID, uuid.UUID, bool) {
	organization := h.organization(request)
	registration, err := uuid.Parse(request.PathValue("registration"))
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "registration is not an identity"})
		return uuid.UUID{}, uuid.UUID{}, false
	}
	return organization, registration, true
}
