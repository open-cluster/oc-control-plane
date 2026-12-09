package postmortem

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

var ErrGenerationConflict = errors.New("a conflicting Postmortem generation operation exists")

type Generation struct {
	OperationID uuid.UUID `json:"operationId"`
	Status      string    `json:"status"`
	Revision    int       `json:"revision,omitempty"`
	Error       string    `json:"error,omitempty"`
}

type handlerStore interface {
	Store
	QueuePostmortemGeneration(ctx context.Context, who authz.Principal, org, incident, operation uuid.UUID, regenerate bool, human HumanInput) (Generation, error)
	PostmortemGeneration(ctx context.Context, org, incident, operation uuid.UUID) (Generation, error)
}
