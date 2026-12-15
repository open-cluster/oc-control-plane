package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

type SessionConflict struct {
	DetectedAt    time.Time
	DistinctHosts int
}

func (p *Database) RecordSessionConflict(
	ctx context.Context,
	organization uuid.UUID,
	registrationID uuid.UUID,
	distinctHosts int,
) error {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return err
	}
	transaction, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("recording a session conflict: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()

	queries := p.queries.WithTx(transaction)
	count, err := queries.RecordRelaySessionConflict(ctx, dbgen.RecordRelaySessionConflictParams{
		OrgID: organization, RegistrationID: registrationID, DistinctHosts: int64(distinctHosts),
	})
	if err != nil {
		return fmt.Errorf("recording a session conflict: %w", err)
	}
	if count == 0 {
		return fmt.Errorf("recording a session conflict: registration %s not found", registrationID)
	}

	if err = writeEvent(ctx, queries, audit.Event{
		Organization: organization.String(),
		Actor:        audit.System("relay session guard"),
		Action:       audit.ActionRelaySessionConflictDetected,
		Target:       audit.Target{Kind: audit.TargetRelay, ID: registrationID.String()},
		Outcome:      audit.OutcomeAllowed,
		Detail:       audit.Detail{"distinctHosts": distinctHosts},
	}); err != nil {
		return err
	}
	if err = transaction.Commit(ctx); err != nil {
		return fmt.Errorf("recording a session conflict: %w", err)
	}
	return nil
}

func (p *Database) SessionConflict(
	ctx context.Context, organization uuid.UUID, registrationID uuid.UUID,
) (SessionConflict, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return SessionConflict{}, err
	}
	row, err := p.queries.RelaySessionConflict(ctx, dbgen.RelaySessionConflictParams{
		OrgID: organization, RegistrationID: registrationID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return SessionConflict{}, nil
	}
	if err != nil {
		return SessionConflict{}, fmt.Errorf("reading a session conflict: %w", err)
	}
	if err := checkFiniteTimestamps(row.SessionConflictAt); err != nil {
		return SessionConflict{}, fmt.Errorf("reading a session conflict: %w", err)
	}
	if !row.SessionConflictAt.Valid {
		return SessionConflict{}, nil
	}
	return SessionConflict{DetectedAt: row.SessionConflictAt.Time, DistinctHosts: int(row.SessionConflictHosts)}, nil
}

type ConflictWithdrawal int

const (
	WithdrawalRelayUnknown ConflictWithdrawal = iota + 1
	WithdrawalNothingMarked
	WithdrawalRecorded
)

func (p *Database) ClearSessionConflict(
	ctx context.Context,
	principal authz.Principal,
	organization uuid.UUID,
	registrationID uuid.UUID,
) (ConflictWithdrawal, error) {
	if principal.Organization() != organization {
		return 0, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return 0, err
	}
	transaction, err := pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("withdrawing a session conflict: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()

	queries := p.queries.WithTx(transaction)
	count, err := queries.ClearRelaySessionConflict(ctx, dbgen.ClearRelaySessionConflictParams{
		OrgID: organization, RegistrationID: registrationID,
	})
	if err != nil {
		return 0, fmt.Errorf("withdrawing a session conflict: %w", err)
	}
	if count == 0 {
		return p.explainUnwithdrawn(ctx, organization, registrationID)
	}

	if err = writeEvent(ctx, queries, audit.Event{
		Organization:  organization.String(),
		Actor:         principal.Actor(),
		Action:        audit.ActionRelaySessionConflictCleared,
		Target:        audit.Target{Kind: audit.TargetRelay, ID: registrationID.String()},
		Outcome:       audit.OutcomeAllowed,
		SourceAddress: principal.SourceAddress(),
		RequestID:     principal.RequestID(),
		Detail: audit.Detail{
			"severity": "warning",
			"effect":   "a relay credential-theft finding was destroyed",
		},
	}); err != nil {
		return 0, err
	}
	if err = transaction.Commit(ctx); err != nil {
		return 0, fmt.Errorf("withdrawing a session conflict: %w", err)
	}
	return WithdrawalRecorded, nil
}

func (p *Database) explainUnwithdrawn(
	ctx context.Context, organization uuid.UUID, registrationID uuid.UUID,
) (ConflictWithdrawal, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return 0, err
	}
	_, err := p.queries.RelayRegistrationExists(ctx, dbgen.RelayRegistrationExistsParams{
		OrgID: organization, RegistrationID: registrationID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return WithdrawalRelayUnknown, nil
	}
	if err != nil {
		return 0, fmt.Errorf("withdrawing a session conflict: %w", err)
	}
	return WithdrawalNothingMarked, nil
}
