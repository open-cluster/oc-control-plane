package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

var (
	ErrNotAMember  = authz.ErrNotAMember
	ErrAuditFailed = audit.ErrWriteFailed
)

func (p *Database) RecordEvent(
	ctx context.Context, organization uuid.UUID, event audit.Event,
) error {
	if _, err := p.poolForOrganization(organization); err != nil {
		return err
	}
	return writeEvent(ctx, p.queries, event)
}

func writeEvent(ctx context.Context, queries *dbgen.Queries, event audit.Event) error {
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

	if err := queries.InsertAuditEvent(ctx, dbgen.InsertAuditEventParams{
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
	ctx context.Context, queries *dbgen.Queries, principal authz.Principal,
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
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return audit.List{}, err
	}
	before, beforeID, err := decodeCursor(page.After, "-occurredAt")
	if err != nil {
		return audit.List{}, err
	}

	limit := pageLimit(page.Limit)
	rows, err := pool.Query(ctx, `
		SELECT event_id, actor_kind, actor_id, actor_display_name, action, target_kind,
		       target_id, outcome, source_address, request_id, detail, occurred_at
		  FROM audit_event
		 WHERE org_id = $1
		   AND ($2::TIMESTAMPTZ IS NULL
		        OR (occurred_at, event_id) < ($2::TIMESTAMPTZ, $3::UUID))
		 ORDER BY occurred_at DESC, event_id DESC
		 LIMIT $4`,
		organization, before, beforeID, limit+1)
	if err != nil {
		return audit.List{}, fmt.Errorf("reading the audit trail: %w", err)
	}
	defer rows.Close()

	events := make([]audit.Recorded, 0, limit)
	var (
		next   string
		lastAt time.Time
		lastID uuid.UUID
	)
	for rows.Next() {
		var (
			id       uuid.UUID
			recorded audit.Recorded
			kind     int16
			outcome  int16
			action   string
			target   string
			detail   []byte
		)
		if err := rows.Scan(&id, &kind, &recorded.Actor.ID, &recorded.Actor.DisplayName,
			&action, &target, &recorded.Target.ID, &outcome, &recorded.SourceAddress,
			&recorded.RequestID, &detail, &recorded.OccurredAt); err != nil {
			return audit.List{}, fmt.Errorf("scanning an audit event: %w", err)
		}
		if len(events) == limit {
			next = encodeCursor("-occurredAt", lastAt, lastID)
			break
		}
		recorded.ID = id.String()
		recorded.Organization = organization.String()
		recorded.Actor.Kind = audit.ActorKind(kind)
		recorded.Action = audit.Action(action)
		recorded.Target.Kind = audit.TargetKind(target)
		recorded.Outcome = audit.Outcome(outcome)
		if err := json.Unmarshal(detail, &recorded.Detail); err != nil {
			return audit.List{}, fmt.Errorf("decoding an audit detail: %w", err)
		}
		events = append(events, recorded)
		lastAt, lastID = recorded.OccurredAt, id
	}
	if err := rows.Err(); err != nil {
		return audit.List{}, fmt.Errorf("reading the audit trail: %w", err)
	}
	return audit.List{Events: events, Next: next}, nil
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
	// The pruning permission is transaction-local; a session setting could leak through the
	// connection pool and authorize unrelated deletes.
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return 0, err
	}
	if limit <= 0 {
		return 0, nil
	}

	transaction, err := pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("beginning an audit prune: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()

	if _, err = transaction.Exec(ctx,
		`SELECT set_config('opencluster.audit_retention', 'pruning', TRUE)`); err != nil {
		return 0, fmt.Errorf("declaring the audit prune: %w", err)
	}

	tag, err := transaction.Exec(ctx, `
		DELETE FROM audit_event
		 WHERE event_id IN (
		       SELECT event_id
		         FROM audit_event
		        WHERE org_id = $1 AND occurred_at < $2
		        ORDER BY occurred_at, event_id
		        LIMIT $3
		       )`,
		organization, before, limit)
	if err != nil {
		return 0, fmt.Errorf("pruning audit events: %w", err)
	}
	if err = transaction.Commit(ctx); err != nil {
		return 0, fmt.Errorf("committing an audit prune: %w", err)
	}
	return tag.RowsAffected(), nil
}
