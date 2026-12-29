package conversation

import (
	"context"
	"net/http"
)

type Preferences struct {
	Pinned   *bool `json:"pinned"`
	Archived *bool `json:"archived"`
}

func (h Handlers) preferences(w http.ResponseWriter, r *http.Request) {
	who, org, id, ok := h.addressed(w, r)
	if !ok {
		return
	}
	var changes Preferences
	if !h.decode(w, r, &changes) {
		return
	}
	if changes.Pinned == nil && changes.Archived == nil {
		writeJSON(w, http.StatusBadRequest, errorView{Error: "give pinned or archived"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	if err := h.Store.SetConversationPreferences(ctx, who, org, id, changes); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
