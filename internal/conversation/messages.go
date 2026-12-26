package conversation

import (
	"context"
	"net/http"
	"net/url"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
)

func (h Handlers) activity(writer http.ResponseWriter, request *http.Request) {
	h.listConversation(writer, request, true)
}
func (h Handlers) messages(writer http.ResponseWriter, request *http.Request) {
	h.listConversation(writer, request, false)
}

func (h Handlers) listConversation(writer http.ResponseWriter, request *http.Request, activity bool) {
	_, org, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	values, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "query parameters are malformed"})
		return
	}
	query, err := listing.Parse(values, listing.Spec{})
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()

	if activity {
		items, next, err := h.Store.ConversationActivity(ctx, org, id, query.Limit, query.Cursor)
		if err != nil {
			h.fail(writer, request, err)
			return
		}
		writeJSON(writer, http.StatusOK, listing.NewPage(items, next, nil))
		return
	}
	page, err := h.Store.ConversationMessages(ctx, org, id, query.Limit, query.Cursor)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	items := make([]messageView, 0, len(page.Messages))
	for _, message := range page.Messages {
		items = append(items, messageViewOf(message))
	}
	writeJSON(writer, http.StatusOK, listing.NewPage(items, page.Next, nil))
}
