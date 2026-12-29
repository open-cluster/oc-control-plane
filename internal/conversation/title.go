package conversation

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

type Changes struct {
	Title      string
	SetProject bool
	ProjectID  uuid.UUID
}

func (h Handlers) update(writer http.ResponseWriter, request *http.Request) {
	principal, org, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	var input struct {
		Title     *string         `json:"title"`
		ProjectID json.RawMessage `json:"projectId"`
	}
	if !h.decode(writer, request, &input) {
		return
	}
	changes := Changes{SetProject: input.ProjectID != nil}
	if input.Title != nil {
		changes.Title = strings.TrimSpace(*input.Title)
	}
	if (input.Title != nil || !changes.SetProject) && changes.Title == "" ||
		utf8.RuneCountInString(changes.Title) > MaxTitleLength || strings.ContainsRune(changes.Title, 0) {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "give a title of at most 512 characters"})
		return
	}
	if changes.SetProject && string(input.ProjectID) != "null" {
		if err := json.Unmarshal(input.ProjectID, &changes.ProjectID); err != nil || changes.ProjectID == uuid.Nil {
			writeJSON(writer, http.StatusBadRequest, errorView{Error: "invalid projectId"})
			return
		}
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	if err := h.Store.UpdateConversation(ctx, principal, org, id, changes); err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func FallbackTitle(text string) string {
	if title := CleanAutomaticTitle(text); title != "" {
		return title
	}
	return "New conversation"
}

func CleanAutomaticTitle(text string) string {
	text = strings.Map(func(r rune) rune {
		switch {
		case unicode.IsSpace(r), r == '<', r == '>':
			return ' '
		case unicode.IsControl(r), unicode.Is(unicode.Cf, r):
			return -1
		default:
			return r
		}
	}, text)
	text = strings.Trim(strings.Join(strings.Fields(text), " "), " \"'`#*_")
	return strings.TrimSpace(TruncateText(text, 72))
}
