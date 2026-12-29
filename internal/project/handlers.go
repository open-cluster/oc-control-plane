package project

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

type Handlers struct{ Store Store }

const base = "/api/v1/projects"
const item = base + "/{project}"

func (h Handlers) Routes() []authz.Route {
	return []authz.Route{
		{Method: http.MethodGet, Pattern: base, Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.list)},
		{Method: http.MethodPost, Pattern: base, Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.create)},
		{Method: http.MethodGet, Pattern: item, Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.detail)},
		{Method: http.MethodPatch, Pattern: item, Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.detail)},
		{Method: http.MethodDelete, Pattern: item, Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.detail)},
		{Method: http.MethodGet, Pattern: item + "/members", Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.members)},
		{Method: http.MethodGet, Pattern: item + "/eligible-members", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.members)},
		{Method: http.MethodPut, Pattern: item + "/members/{user}", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.member)},
		{Method: http.MethodDelete, Pattern: item + "/members/{user}", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.member)},
	}
}

func (h Handlers) list(w http.ResponseWriter, r *http.Request) {
	page, err := listing.Parse(r.URL.Query(), listing.Spec{})
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	items, next, err := h.Store.Projects(ctx, who, who.Organization(), page.Limit, page.Cursor)
	if err != nil {
		fail(w, err)
		return
	}
	respond(w, http.StatusOK, listing.NewPage(items, next, nil))
}

func decodeChanges(w http.ResponseWriter, r *http.Request) (Changes, bool) {
	var in Changes
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if dec.Decode(&in) != nil || !errors.Is(dec.Decode(new(json.RawMessage)), io.EOF) {
		badRequest(w, "invalid project request")
		return in, false
	}
	if in.Instructions != nil {
		*in.Instructions = strings.TrimSpace(*in.Instructions)
	}
	if in.Name != nil {
		*in.Name = strings.TrimSpace(*in.Name)
	}
	if in.Description != nil {
		*in.Description = strings.TrimSpace(*in.Description)
	}
	switch {
	case in.Name == nil && (r.Method == http.MethodPost || in.Description == nil && in.Instructions == nil):
		badRequest(w, "provide a project name")
	case in.Name != nil && (*in.Name == "" || utf8.RuneCountInString(*in.Name) > 120 || strings.ContainsRune(*in.Name, 0)):
		badRequest(w, "give a name of 1 to 120 characters")
	case in.Instructions != nil && (utf8.RuneCountInString(*in.Instructions) > 1024 || strings.ContainsRune(*in.Instructions, 0)):
		badRequest(w, "give instructions of at most 1024 characters")
	case in.Description != nil && (utf8.RuneCountInString(*in.Description) > 512 || strings.ContainsRune(*in.Description, 0)):
		badRequest(w, "give a description of at most 512 characters")
	default:
		return in, true
	}
	return in, false
}

func (h Handlers) create(w http.ResponseWriter, r *http.Request) {
	in, ok := decodeChanges(w, r)
	if !ok {
		return
	}
	p := Project{ID: uuid.New(), Name: *in.Name, CanManage: true}
	if in.Instructions != nil {
		p.Instructions = *in.Instructions
	}
	if in.Description != nil {
		p.Description = *in.Description
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	if err := h.Store.CreateProject(ctx, who, who.Organization(), p); err != nil {
		fail(w, err)
		return
	}
	respond(w, http.StatusCreated, map[string]uuid.UUID{"id": p.ID})
}

func (h Handlers) detail(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("project"))
	if err != nil {
		fail(w, ErrUnknown)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	switch r.Method {
	case http.MethodGet:
		p, err := h.Store.Project(ctx, who, who.Organization(), id)
		if err != nil {
			fail(w, err)
			return
		}
		respond(w, http.StatusOK, p)
		return
	case http.MethodPatch:
		changes, ok := decodeChanges(w, r)
		if !ok {
			return
		}
		err = h.Store.UpdateProject(ctx, who, who.Organization(), id, changes)
	case http.MethodDelete:
		err = h.Store.DeleteProject(ctx, who, who.Organization(), id)
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
