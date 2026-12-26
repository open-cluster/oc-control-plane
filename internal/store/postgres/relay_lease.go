package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
	observability "github.com/open-cluster/oc-control-plane/internal/telemetry"
)

type JobClaim struct {
	RegistrationID uuid.UUID
	SessionID      uuid.UUID
	LeaseFor       time.Duration
	Capacity       int
}

func (p *Database) ClaimJobs(
	ctx context.Context,
	organization uuid.UUID,
	claim JobClaim,
) ([]RelayJob, error) {
	// Claiming commits before delivery so a crash leaves recoverable leased work. Each claim
	// raises the epoch, fencing results from executions whose lease expired.
	if err := requireOrganizationID(organization); err != nil {
		return nil, err
	}

	rows, err := p.queries.ClaimRelayJobs(ctx, dbgen.ClaimRelayJobsParams{
		OrgID:          organization,
		RegistrationID: claim.RegistrationID,
		SessionID:      claim.SessionID,
		LeaseFor:       claim.LeaseFor.String(),
		Capacity:       int64(claim.Capacity),
	})
	if err != nil {
		return nil, fmt.Errorf("claiming jobs: %w", err)
	}

	var claimed []RelayJob
	for _, row := range rows {
		if row.CapabilityVersion < 0 {
			return nil, fmt.Errorf("reading claimed job: negative capability version %d", row.CapabilityVersion)
		}
		observability.RelayDispatch(ctx, time.Since(row.CreatedAt))
		claimed = append(claimed, RelayJob{
			ID:                row.JobID,
			IntegrationID:     row.IntegrationID,
			RegistrationID:    row.RegistrationID,
			CapabilityID:      row.CapabilityID,
			CapabilityVersion: uint32(row.CapabilityVersion),
			Arguments:         row.Arguments,
			LeaseSession:      row.LeaseSession.Bytes,
			LeaseEpoch:        row.LeaseEpoch,
		})
	}
	return claimed, nil
}

type InFlightJob struct {
	JobID      uuid.UUID
	LeaseEpoch int64
}

type LeaseAdoption struct {
	RegistrationID uuid.UUID
	SessionID      uuid.UUID
	LeaseFor       time.Duration
	InFlight       []InFlightJob
}

func (p *Database) AdoptInFlightLeases(
	ctx context.Context, organization uuid.UUID, adoption LeaseAdoption,
) ([]uuid.UUID, error) {
	// Adoption may only move an existing lease for this registration at the declared epoch;
	// the epoch stays unchanged so the result already in flight remains valid.
	if len(adoption.InFlight) == 0 {
		return nil, nil
	}
	if err := requireOrganizationID(organization); err != nil {
		return nil, err
	}

	jobs := make([]uuid.UUID, 0, len(adoption.InFlight))
	epochs := make([]int64, 0, len(adoption.InFlight))
	for _, declared := range adoption.InFlight {
		jobs = append(jobs, declared.JobID)
		epochs = append(epochs, declared.LeaseEpoch)
	}

	adopted, err := p.queries.AdoptRelayJobLeases(ctx, dbgen.AdoptRelayJobLeasesParams{
		OrgID:          organization,
		RegistrationID: adoption.RegistrationID,
		SessionID:      adoption.SessionID,
		LeaseFor:       adoption.LeaseFor.String(),
		JobIds:         jobs,
		LeaseEpochs:    epochs,
	})
	if err != nil {
		return nil, fmt.Errorf("adopting in-flight leases: %w", err)
	}
	return adopted, nil
}

func (p *Database) ReleaseStrandedLeases(
	ctx context.Context,
	organization uuid.UUID,
	registrationID, holder uuid.UUID,
) (int64, error) {
	// Call only after receiving a complete roster. The fence prevents corruption if the roster
	// is wrong, but an omitted execution would be repeated.
	if err := requireOrganizationID(organization); err != nil {
		return 0, err
	}
	released, err := p.queries.ReleaseStrandedRelayLeases(ctx, dbgen.ReleaseStrandedRelayLeasesParams{
		OrgID:          organization,
		RegistrationID: registrationID,
		SessionID:      holder,
	})
	if err != nil {
		return 0, fmt.Errorf("releasing stranded leases: %w", err)
	}
	return released, nil
}
