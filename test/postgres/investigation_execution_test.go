package storage_test

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func claimFixtureInvestigation(ctx context.Context, db *storage.Database) (uuid.UUID, investigation.Investigation, bool, error) {
	org, claim, err := db.ClaimNextAgentExecution(ctx, time.Minute)
	if errors.Is(err, storage.ErrAgentExecutionUnavailable) {
		return uuid.Nil, investigation.Investigation{}, false, nil
	}
	if err != nil {
		return uuid.Nil, investigation.Investigation{}, false, err
	}
	opened, err := db.Investigation(ctx, org, claim.InvestigationID)
	return org, opened, err == nil, err
}
