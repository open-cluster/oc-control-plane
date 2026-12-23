package postmortem

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

const (
	requestTimeout  = 30 * time.Second
	maxRequestBytes = 64 * 1024
)

type Handlers struct {
	Store               handlerStore
	GenerationAvailable bool
	Logger              *slog.Logger
}

func (h Handlers) Routes() []authz.Route {
	const base = "/api/v1/incidents/{incident}/postmortem"
	return []authz.Route{
		{
			Method:     http.MethodGet,
			Pattern:    base,
			Permission: authz.PostmortemRead,
			Handler:    http.HandlerFunc(h.get),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base,
			Permission: authz.PostmortemWrite,
			Handler:    http.HandlerFunc(h.generate),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base + "/regenerate",
			Permission: authz.PostmortemWrite,
			Handler:    http.HandlerFunc(h.regenerate),
		},
		{
			Method:     http.MethodGet,
			Pattern:    base + "/operations/{operation}",
			Permission: authz.PostmortemRead,
			Handler:    http.HandlerFunc(h.generation),
		},
		{
			Method:     http.MethodPatch,
			Pattern:    base,
			Permission: authz.PostmortemWrite,
			Handler:    http.HandlerFunc(h.correct),
		},
		{
			Method:     http.MethodPost,
			Pattern:    base + "/review",
			Permission: authz.PostmortemWrite,
			Handler:    http.HandlerFunc(h.review),
		},
	}
}

func (h Handlers) get(writer http.ResponseWriter, request *http.Request) {
	organization, incident, _, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), requestTimeout)
	defer cancel()
	found, err := h.Store.Postmortem(ctx, organization, incident)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, found)
}

func (h Handlers) generate(writer http.ResponseWriter, request *http.Request) {
	h.queueGeneration(writer, request, false)
}

func (h Handlers) regenerate(writer http.ResponseWriter, request *http.Request) {
	h.queueGeneration(writer, request, true)
}

func (h Handlers) queueGeneration(writer http.ResponseWriter, request *http.Request, regenerate bool) {
	org, incident, principal, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	var human HumanInput
	if !decodeOptional(writer, request, &human) {
		return
	}
	if !h.GenerationAvailable {
		h.fail(writer, request, ErrGenerationUnavailable)
		return
	}
	id := uuid.New()
	if key := strings.TrimSpace(request.Header.Get("Idempotency-Key")); key != "" {
		parsed, err := uuid.Parse(key)
		if err != nil || parsed == uuid.Nil {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: "Idempotency-Key must be a UUID"})
			return
		}
		id = parsed
	}
	ctx, cancel := context.WithTimeout(request.Context(), requestTimeout)
	defer cancel()
	found, err := h.Store.QueuePostmortemGeneration(ctx, principal, org, incident, id, regenerate, human)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Set("Location", "/api/v1/incidents/"+incident.String()+"/postmortem/operations/"+id.String())
	writeJSON(writer, http.StatusAccepted, found)
}

func (h Handlers) generation(writer http.ResponseWriter, request *http.Request) {
	org, incident, _, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	operation, err := uuid.Parse(request.PathValue("operation"))
	if err != nil || operation == uuid.Nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "operation is not an identity"})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), requestTimeout)
	defer cancel()
	found, err := h.Store.PostmortemGeneration(ctx, org, incident, operation)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusOK, found)
}

func (h Handlers) correct(writer http.ResponseWriter, request *http.Request) {
	organization, incident, principal, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	var corrections Corrections
	if !decodeRequired(writer, request, &corrections) {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), requestTimeout)
	defer cancel()
	found, err := h.Store.Correct(ctx, principal, organization, incident, corrections)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, found)
}

func (h Handlers) review(writer http.ResponseWriter, request *http.Request) {
	organization, incident, principal, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), requestTimeout)
	defer cancel()
	found, err := h.Store.Review(ctx, principal, organization, incident)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Status           Status     `json:"status"`
		Revision         int        `json:"revision"`
		ReviewedAt       time.Time  `json:"reviewedAt"`
		ReviewedByUserID *uuid.UUID `json:"reviewedByUserId,omitempty"`
	}{
		Status:           found.Status,
		Revision:         found.Revision,
		ReviewedAt:       found.ReviewedAt,
		ReviewedByUserID: found.ReviewedByUserID,
	})
}

func (h Handlers) addressed(
	writer http.ResponseWriter,
	request *http.Request,
) (uuid.UUID, uuid.UUID, authz.Principal, bool) {
	principal := authz.MustPrincipal(request.Context())
	organization := principal.Organization()
	incidentID, err := uuid.Parse(request.PathValue("incident"))
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "incident is not an identity"})
		return uuid.UUID{}, uuid.Nil, authz.Principal{}, false
	}
	return organization, incidentID, principal, true
}

func (h Handlers) fail(writer http.ResponseWriter, request *http.Request, err error) {
	switch {
	case errors.Is(err, authz.ErrNotAMember):
		writeJSON(writer, http.StatusForbidden, errorView{Error: "postmortem access is forbidden"})
	case errors.Is(err, ErrUnknown):
		writeJSON(writer, http.StatusNotFound, errorView{Error: "postmortem not found"})
	case errors.Is(err, ErrUnavailableEvidence):
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
	case errors.Is(err, ErrGenerationUnavailable):
		writeJSON(writer, http.StatusServiceUnavailable, errorView{Error: err.Error()})
	case errors.Is(err, ErrSnapshotTooLarge):
		writeJSON(writer, http.StatusUnprocessableEntity, errorView{Error: err.Error()})
	case errors.Is(err, ErrNotEligible), errors.Is(err, ErrLegacyDocument):
		writeJSON(writer, http.StatusConflict, errorView{Error: err.Error()})
	case errors.Is(err, ErrGenerationConflict), errors.Is(err, ErrAlreadyExists), errors.Is(err, ErrAlreadyReviewed), errors.Is(err, ErrRevisionChanged), errors.Is(err, ErrSourceChanged):
		writeJSON(writer, http.StatusConflict, errorView{Error: err.Error()})
	default:
		if h.Logger != nil {
			h.Logger.ErrorContext(request.Context(), "postmortem request failed",
				slog.String("error", err.Error()))
		}
		writeJSON(writer, http.StatusInternalServerError, errorView{Error: "request failed"})
	}
}

type errorView struct {
	Error string `json:"error"`
}

func decodeOptional(writer http.ResponseWriter, request *http.Request, into any) bool {
	return decodeBody(writer, request, into, true)
}
func decodeRequired(writer http.ResponseWriter, request *http.Request, into any) bool {
	return decodeBody(writer, request, into, false)
}
func decodeBody(writer http.ResponseWriter, request *http.Request, into any, optional bool) bool {
	body := http.MaxBytesReader(writer, request.Body, maxRequestBytes)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		if optional && errors.Is(err, io.EOF) {
			return true
		}
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "request body is not understood"})
		return false
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "request body is not understood"})
		return false
	}
	return true
}

func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}
