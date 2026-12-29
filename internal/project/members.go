package project

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

func (h Handlers) members(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("project"))
	if err != nil {
		fail(w, ErrUnknown)
		return
	}
	eligible := strings.HasSuffix(r.URL.Path, "/eligible-members")
	page, err := listing.Parse(r.URL.Query(), listing.Spec{Searchable: eligible})
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	if eligible && page.Search == "" {
		badRequest(w, "enter a display name or user ID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	members, next, err := h.Store.ProjectMembers(ctx, who, who.Organization(), id, eligible, page.Search, page.Limit, page.Cursor)
	if err != nil {
		fail(w, err)
		return
	}
	respond(w, http.StatusOK, listing.NewPage(members, next, nil))
}

func (h Handlers) member(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("project"))
	if err != nil {
		fail(w, ErrUnknown)
		return
	}
	user, err := uuid.Parse(r.PathValue("user"))
	if err != nil {
		fail(w, ErrUnknown)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	if err := h.Store.SetProjectMember(ctx, who, who.Organization(), id, user, r.Method == http.MethodPut); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
