package investigation

import (
	"context"
	"net/http"

	"github.com/open-cluster/oc-control-plane/internal/api/sse"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/execution"
)

func (h Handlers) streamEvents(writer http.ResponseWriter, request *http.Request) {
	organization, id, ok := h.addressed(writer, request)
	if !ok {
		return
	}
	sse.Stream(writer, request, h.StreamContext, h.Resolve, authz.InvestigationRead, false, nil,
		func(ctx context.Context) (execution.Snapshot, error) {
			snapshot, err := h.Store.InvestigationExecutionSnapshot(ctx, organization, id)
			if err == nil && snapshot.Status == execution.Completed {
				snapshot.ConclusionURL = "/api/v1/investigations/" + id.String()
			}
			return snapshot, err
		}, h.fail)
}
