package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

type StoredJobOutcome struct {
	Status     JobStatus
	Result     []byte
	TerminalAt time.Time
}

func (p *Database) JobOutcome(
	ctx context.Context, organization uuid.UUID, jobID uuid.UUID,
) (StoredJobOutcome, bool, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return StoredJobOutcome{}, false, err
	}
	row, err := p.queries.GetRelayJobOutcome(ctx, dbgen.GetRelayJobOutcomeParams{
		OrgID: organization, JobID: jobID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return StoredJobOutcome{}, false, nil
	}
	if err != nil {
		return StoredJobOutcome{}, false, fmt.Errorf("reading job outcome: %w", err)
	}
	if err := checkFiniteTimestamps(row.TerminalAt); err != nil {
		return StoredJobOutcome{}, false, fmt.Errorf("reading job outcome: %w", err)
	}
	outcome := StoredJobOutcome{
		Status:     JobStatus(row.Status),
		Result:     row.Result,
		TerminalAt: row.TerminalAt.Time,
	}
	terminal := outcome.Status == JobSucceeded || outcome.Status == JobFailed || outcome.Status == JobCancelled
	return outcome, terminal, nil
}

var ErrResultRefused = errors.New("job result refused")

type ResultRefusal int

const (
	ResultAlreadyRecorded ResultRefusal = iota + 1
	ResultFenceSuperseded
	ResultJobUnknown
	ResultLeaseNotHeld
)

func (r ResultRefusal) String() string {
	switch r {
	case ResultAlreadyRecorded:
		return "already recorded"
	case ResultFenceSuperseded:
		return "lease superseded"
	case ResultJobUnknown:
		return "job unknown"
	case ResultLeaseNotHeld:
		return "lease held by another session"
	default:
		return "unrecognised"
	}
}

type JobOutcome struct {
	Status JobStatus
	Result []byte
}

func (p *Database) RecordResult(
	ctx context.Context,
	organization uuid.UUID,
	fence JobFence,
	outcome JobOutcome,
) (ResultRefusal, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return 0, err
	}

	recorded, err := p.queries.RecordRelayJobResult(ctx, dbgen.RecordRelayJobResultParams{
		OrgID:      organization,
		JobID:      fence.JobID,
		SessionID:  fence.LeaseSession,
		LeaseEpoch: fence.LeaseEpoch,
		Status:     int16(outcome.Status),
		Result:     outcome.Result,
	})
	if err != nil {
		return 0, fmt.Errorf("recording job result: %w", err)
	}
	if recorded == 1 {
		return 0, nil
	}
	return p.explainRefusedResult(ctx, organization, fence)
}

func (p *Database) explainRefusedResult(
	ctx context.Context,
	organization uuid.UUID,
	fence JobFence,
) (ResultRefusal, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return 0, err
	}

	row, err := p.queries.GetRelayJobFence(ctx, dbgen.GetRelayJobFenceParams{
		JobID: fence.JobID, OrgID: organization,
	})
	status := JobStatus(row.Status)
	switch {
	case err != nil && errors.Is(err, pgx.ErrNoRows):
		return ResultJobUnknown, ErrResultRefused
	case err != nil:
		return 0, fmt.Errorf("auditing refused result: %w", err)
	case status != JobPending && status != JobLeased:
		return ResultAlreadyRecorded, ErrResultRefused
	case row.LeaseEpoch > fence.LeaseEpoch:
		return ResultFenceSuperseded, ErrResultRefused
	default:
		return ResultLeaseNotHeld, ErrResultRefused
	}
}
