package project

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func badRequest(w http.ResponseWriter, message string) {
	respond(w, http.StatusBadRequest, map[string]string{"error": message})
}

func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrUnknown), errors.Is(err, authz.ErrNotAMember):
		respond(w, http.StatusNotFound, map[string]string{"error": "project or member not found"})
	case errors.Is(err, listing.ErrBadCursor):
		badRequest(w, err.Error())
	case errors.Is(err, audit.ErrWriteFailed):
		respond(w, http.StatusServiceUnavailable, map[string]string{"error": "could not record the change"})
	default:
		respond(w, http.StatusInternalServerError, map[string]string{"error": "request failed"})
	}
}
