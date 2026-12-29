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
		{Method: http.MethodPatch, Pattern: item + "/preferences", Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.preferences)},
		{Method: http.MethodGet, Pattern: item + "/members", Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.members)},
		{Method: http.MethodGet, Pattern: item + "/eligible-members", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.members)},
		{Method: http.MethodPut, Pattern: item + "/members/{user}", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.member)},
		{Method: http.MethodDelete, Pattern: item + "/members/{user}", Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.member)},
	}
}

func (h Handlers) list(w http.ResponseWriter, r *http.Request) {
	page, err := listing.Parse(r.URL.Query(), listing.Spec{Filters: []string{"pinned"}})
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	var pinned *bool
	if value := page.Filter("pinned"); value != "" {
		if value != "true" && value != "false" {
			badRequest(w, "pinned must be true or false")
			return
		}
		isPinned := value == "true"
		pinned = &isPinned
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	items, next, err := h.Store.Projects(ctx, who, who.Organization(), pinned, page.Limit, page.Cursor)
	if err != nil {
		fail(w, err)
		return
	}
	respond(w, http.StatusOK, listing.NewPage(items, next, nil))
}

func (h Handlers) preferences(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("project"))
	if err != nil {
		fail(w, ErrUnknown)
		return
	}
	var in struct {
		Pinned *bool `json:"pinned"`
	}
	if !decodeRequest(w, r, &in) {
		return
	}
	if in.Pinned == nil {
		badRequest(w, "provide pinned as true or false")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	who := authz.MustPrincipal(ctx)
	if err := h.Store.SetProjectPinned(ctx, who, who.Organization(), id, *in.Pinned); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	dec.DisallowUnknownFields()
	if dec.Decode(dst) != nil || !errors.Is(dec.Decode(new(json.RawMessage)), io.EOF) {
		badRequest(w, "invalid project request")
		return false
	}
	return true
}

func decodeChanges(w http.ResponseWriter, r *http.Request) (Changes, bool) {
	var in Changes
	if !decodeRequest(w, r, &in) {
		return in, false
	}
	if in.Name != nil {
		*in.Name = strings.TrimSpace(*in.Name)
	}
	if in.Description != nil {
		*in.Description = strings.TrimSpace(*in.Description)
	}
	switch {
	case in.Name == nil && (r.Method == http.MethodPost || in.Description == nil):
		badRequest(w, "provide a project name")
	case in.Name != nil && (*in.Name == "" || utf8.RuneCountInString(*in.Name) > 120 || strings.ContainsRune(*in.Name, 0)):
		badRequest(w, "give a name of 1 to 120 characters")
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
