package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	dbgen2 "github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

var (
	ErrNotAMember  = authz.ErrNotAMember
	ErrAuditFailed = audit.ErrWriteFailed
)

func (p *Database) RecordEvent(
	ctx context.Context, organization uuid.UUID, event audit.Event,
) error {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return err
	}
	return writeEvent(ctx, p.queries, event)
}

func writeEvent(ctx context.Context, queries *dbgen2.Queries, event audit.Event) error {
	bounded := event.Bounded()
	if bounded.Detail == nil {
		bounded.Detail = audit.Detail{}
	}
	detail, err := json.Marshal(bounded.Detail)
	if err != nil {
		return fmt.Errorf("%w: encoding the detail: %w", ErrAuditFailed, err)
	}
	occurred := bounded.OccurredAt
	if occurred.IsZero() {
		occurred = time.Now().UTC()
	}

	if err := queries.InsertAuditEvent(ctx, dbgen2.InsertAuditEventParams{
		EventID:          uuid.New(),
		Organization:     bounded.Organization,
		ActorKind:        int16(bounded.Actor.Kind),
		ActorID:          bounded.Actor.ID,
		ActorDisplayName: bounded.Actor.DisplayName,
		Action:           string(bounded.Action),
		TargetKind:       string(bounded.Target.Kind),
		TargetID:         bounded.Target.ID,
		Outcome:          int16(bounded.Outcome),
		SourceAddress:    bounded.SourceAddress,
		RequestID:        bounded.RequestID,
		Detail:           detail,
		OccurredAt:       occurred,
	}); err != nil {
		return fmt.Errorf("%w: %w", ErrAuditFailed, err)
	}
	return nil
}

func recordMutationAudit(
	ctx context.Context, queries *dbgen2.Queries, principal authz.Principal,
	action audit.Action, target audit.Target, detail audit.Detail,
) error {
	return writeEvent(ctx, queries, audit.Event{
		Organization:  principal.Organization().String(),
		Actor:         principal.Actor(),
		Action:        action,
		Target:        target,
		Outcome:       audit.OutcomeAllowed,
		SourceAddress: principal.SourceAddress(),
		RequestID:     principal.RequestID(),
		Detail:        detail,
	})
}
func (p *Database) AuditEvents(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	page audit.Page,
) (audit.List, error) {
	if principal.Organization() != organization {
		return audit.List{}, ErrNotAMember
	}
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return audit.List{}, err
	}
	before, beforeID, err := decodeCursor(page.After, "-occurredAt")
	if err != nil {
		return audit.List{}, err
	}

	limit := pageLimit(page.Limit)
	params := dbgen2.ListAuditEventsParams{OrgID: organization, PageSize: int32(limit + 1)}
	if before != nil {
		params.BeforeTime = pgtype.Timestamptz{Time: *before, Valid: true}
		params.BeforeID = pgtype.UUID{Bytes: *beforeID, Valid: true}
	}
	rows, err := p.queries.ListAuditEvents(ctx, params)
	if err != nil {
		return audit.List{}, fmt.Errorf("reading the audit trail: %w", err)
	}
	list := audit.List{Events: make([]audit.Recorded, 0, min(len(rows), limit))}
	if len(rows) > limit {
		last := rows[limit-1]
		list.Next = encodeCursor("-occurredAt", last.OccurredAt, last.EventID)
		rows = rows[:limit]
	}
	for _, row := range rows {
		recorded := audit.Recorded{
			ID: row.EventID.String(),
			Event: audit.Event{
				Organization: organization.String(),
				Actor:        audit.Actor{Kind: audit.ActorKind(row.ActorKind), ID: row.ActorID, DisplayName: row.ActorDisplayName},
				Action:       audit.Action(row.Action), Target: audit.Target{Kind: audit.TargetKind(row.TargetKind), ID: row.TargetID},
				Outcome: audit.Outcome(row.Outcome), SourceAddress: row.SourceAddress, RequestID: row.RequestID,
				OccurredAt: row.OccurredAt,
			},
		}
		if err := json.Unmarshal(row.Detail, &recorded.Detail); err != nil {
			return audit.List{}, fmt.Errorf("decoding an audit detail: %w", err)
		}
		list.Events = append(list.Events, recorded)
	}
	return list, nil
}

func (p *Database) DeclaredRetentions(ctx context.Context) ([]audit.Retention, error) {
	rows, err := p.queries.DeclaredAuditRetentions(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading retention schedules: %w", err)
	}
	var declared []audit.Retention
	for _, row := range rows {
		declared = append(declared, audit.Retention{Organization: row.OrgID, Days: int(row.AuditRetentionDays)})
	}
	return declared, nil
}

func (p *Database) PruneEventsBefore(
	ctx context.Context, organization uuid.UUID, before time.Time, limit int,
) (int64, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return 0, err
	}
	if limit <= 0 {
		return 0, nil
	}

	var deleted int64
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		// A session-level setting could leak through the pool and authorize unrelated deletes.
		if err := queries.AllowAuditPruning(ctx); err != nil {
			return fmt.Errorf("declaring the audit prune: %w", err)
		}
		var err error
		deleted, err = queries.PruneAuditEvents(ctx, dbgen2.PruneAuditEventsParams{
			OrgID: organization, BeforeTime: before, BatchSize: int64(limit),
		})
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("pruning audit events: %w", err)
	}
	return deleted, nil
}

func (p *Database) OrganizationAuditRetention(ctx context.Context, organization uuid.UUID) (int, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return 0, err
	}
	retention, err := p.queries.OrganizationAuditRetention(ctx, organization)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrUnknownOrganization
	}
	if err != nil {
		return 0, fmt.Errorf("reading audit retention: %w", err)
	}
	return int(retention), nil
}

func (p *Database) SetOrganizationAuditRetention(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	retentionDays int,
) error {
	if principal.Organization() != organization {
		return ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		beforeRetention, err := queries.LockOrganizationAuditRetention(ctx, organization)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrUnknownOrganization
		}
		if err != nil {
			return fmt.Errorf("reading the policy: %w", err)
		}
		if err := queries.SetOrganizationAuditRetention(ctx, dbgen2.SetOrganizationAuditRetentionParams{
			OrgID: organization, AuditRetentionDays: int64(retentionDays),
		}); err != nil {
			return fmt.Errorf("writing the policy: %w", err)
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionPolicyChanged,
			audit.Target{Kind: audit.TargetOrganization, ID: organization.String()}, audit.Detail{
				"before": map[string]any{"auditRetentionDays": int(beforeRetention)},
				"after":  map[string]any{"auditRetentionDays": retentionDays},
			})
	})
}
