package storage

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

type JobStatus int16

const (
	JobPending JobStatus = iota
	JobLeased
	JobSucceeded
	JobFailed
	JobCancelled
)

type RelayJob struct {
	ID                uuid.UUID
	ToolRunID         uuid.UUID
	IntegrationID     uuid.UUID
	RegistrationID    uuid.UUID
	CapabilityID      string
	CapabilityVersion uint32
	Arguments         []byte
	LeaseSession      uuid.UUID
	LeaseEpoch        int64
}

type JobFence struct {
	JobID        uuid.UUID
	LeaseSession uuid.UUID
	LeaseEpoch   int64
}

var ErrJobRefused = errors.New("job refused")

func (p *Database) EnqueueAgentToolJob(
	ctx context.Context, org, executionID, leaseToken uuid.UUID, job RelayJob,
) error {
	if job.ToolRunID == uuid.Nil || job.CapabilityVersion > math.MaxInt32 {
		return ErrJobRefused
	}
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		return useExecutionLease(ctx, queries, org, executionID, leaseToken, func(AgentExecution) error {
			inserted, err := queries.EnqueueRelayToolJob(ctx, dbgen.EnqueueRelayToolJobParams{
				OrgID:             org,
				ExecutionID:       executionID,
				JobID:             job.ID,
				ToolRunID:         job.ToolRunID,
				IntegrationID:     job.IntegrationID,
				RegistrationID:    job.RegistrationID,
				CapabilityID:      job.CapabilityID,
				CapabilityVersion: int32(job.CapabilityVersion),
				Arguments:         job.Arguments,
			})
			if err != nil {
				return fmt.Errorf("enqueueing verified job: %w", err)
			}
			if inserted != 1 {
				return ErrJobRefused
			}
			return nil
		})
	})
}

type JobCancellation int

const (
	CancellationRefused JobCancellation = iota + 1
	CancellationRecorded
	CancellationRequested
)

func (c JobCancellation) String() string {
	switch c {
	case CancellationRefused:
		return "refused"
	case CancellationRecorded:
		return "recorded"
	case CancellationRequested:
		return "requested"
	default:
		return "unrecognised"
	}
}

func (p *Database) RequestJobCancellation(
	ctx context.Context, organization uuid.UUID, jobID uuid.UUID,
) (JobCancellation, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return 0, err
	}

	status, err := p.queries.RequestRelayJobCancellation(ctx, dbgen.RequestRelayJobCancellationParams{
		JobID: jobID, OrgID: organization,
	})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return CancellationRefused, nil
	case err != nil:
		return 0, fmt.Errorf("requesting job cancellation: %w", err)
	case JobStatus(status) == JobCancelled:
		return CancellationRecorded, nil
	default:
		return CancellationRequested, nil
	}
}

func (p *Database) PendingCancellations(
	ctx context.Context, organization uuid.UUID, sessionID uuid.UUID,
) ([]JobFence, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return nil, err
	}

	rows, err := p.queries.ListPendingRelayJobCancellations(ctx, dbgen.ListPendingRelayJobCancellationsParams{
		OrgID: organization, SessionID: sessionID,
	})
	if err != nil {
		return nil, fmt.Errorf("reading pending cancellations: %w", err)
	}
	var pending []JobFence
	for _, row := range rows {
		pending = append(pending, JobFence{
			JobID:        row.JobID,
			LeaseSession: row.LeaseSession.Bytes,
			LeaseEpoch:   row.LeaseEpoch,
		})
	}
	return pending, nil
}
