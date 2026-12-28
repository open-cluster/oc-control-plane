package conversation

import (
	"context"
	"net/http"
	"net/url"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/execution"
)

func pageQuery(writer http.ResponseWriter, request *http.Request) (listing.Query, bool) {
	values, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: "query parameters are malformed"})
		return listing.Query{}, false
	}
	query, err := listing.Parse(values, listing.Spec{})
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorView{Error: err.Error()})
		return listing.Query{}, false
	}
	return query, true
}

func (h Handlers) executionToolRuns(writer http.ResponseWriter, request *http.Request) {
	_, org, chat, id, ok := h.executionAddress(writer, request)
	if !ok {
		return
	}
	query, ok := pageQuery(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	items, next, err := h.Store.ExecutionToolRuns(ctx, org, chat, id, query.Limit, query.Cursor)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listing.NewPage(items, next, nil))
}

func (h Handlers) messages(writer http.ResponseWriter, request *http.Request) {
	_, org, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	query, ok := pageQuery(writer, request)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), readTimeout)
	defer cancel()
	page, err := h.Store.ConversationMessages(ctx, org, id, query.Limit, query.Cursor)
	if err != nil {
		h.fail(writer, request, err)
		return
	}
	writer.Header().Add("Vary", "X-OpenCluster-Presentation")
	rich := request.Header.Get("X-OpenCluster-Presentation") == execution.OpenUIFormat
	items := make([]messageView, 0, len(page.Messages))
	for _, message := range page.Messages {
		view := messageViewOf(message)
		if rich {
			if message.Role == RoleUser {
				view.ReplyFormat = message.ReplyFormat
			}
			if message.OpenUILang != "" {
				view.ContentFormat, view.Text = execution.OpenUIFormat, message.OpenUILang
			}
		}
		items = append(items, view)
	}
	writeJSON(writer, http.StatusOK, listing.NewPage(items, page.Next, nil))
}
