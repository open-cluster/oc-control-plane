package kubernetes_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/kubernetes"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestWorkloadReadRequiresExecutionAndToolRunOwnership(t *testing.T) {
	workload := kubernetes.Definition(kubernetes.RelayExecutor{}).Tools[0]
	request := integrations.ToolRequest{
		Integration: integrations.Integration{
			OrgID:   uuid.NewString(),
			RelayID: uuid.New(),
		},
		Arguments: map[string]any{
			"namespace":    "shop",
			"workloadKind": "Deployment",
			"workloadName": "checkout",
		},
	}
	if _, err := workload.Run(t.Context(), request); !errors.Is(err, storage.ErrJobRefused) {
		t.Fatalf("unowned workload read returned %v, want a refusal before enqueueing", err)
	}
}
