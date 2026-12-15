package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/changes"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) OpenInventoryScopes(
	ctx context.Context, organization uuid.UUID,
	registrationID uuid.UUID, requestedInterval time.Duration,
) ([]changes.Scope, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return nil, err
	}
	seconds := int64(requestedInterval / time.Second)
	if seconds < 1 {
		return nil, fmt.Errorf("a non-positive synchronization interval cannot be requested")
	}

	rows, err := p.queries.OpenRelayInventoryScopes(ctx, dbgen.OpenRelayInventoryScopesParams{
		OrgID:           organization,
		RegistrationID:  registrationID,
		IntervalSeconds: seconds,
	})
	if err != nil {
		return nil, fmt.Errorf("opening inventory scopes: %w", err)
	}
	var scopes []changes.Scope
	for _, row := range rows {
		scopes = append(scopes, changes.Scope{
			IntegrationID:     row.IntegrationID,
			PolicyRevision:    row.PolicyRevision,
			RequestedInterval: time.Duration(row.RequestedIntervalSeconds) * time.Second,
		})
	}
	return scopes, nil
}

func (p *Database) RecordInventoryDelta(
	ctx context.Context, organization uuid.UUID,
	registrationID uuid.UUID, delta changes.Delta,
) (changes.Recorded, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return changes.Recorded{}, err
	}

	transaction, err := pool.Begin(ctx)
	if err != nil {
		return changes.Recorded{}, fmt.Errorf("beginning a change delta: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()

	queries := p.queries.WithTx(transaction)
	_, err = queries.LockRelayInventoryIntegration(ctx, dbgen.LockRelayInventoryIntegrationParams{
		OrgID: organization, IntegrationID: delta.IntegrationID, RegistrationID: registrationID,
	})
	if err == pgx.ErrNoRows {
		return changes.Recorded{Refused: true}, nil
	}
	if err != nil {
		return changes.Recorded{}, fmt.Errorf("resolving a delta's integration: %w", err)
	}

	ordered := slices.SortedFunc(slices.Values(delta.Changes), compareChanges)
	inserted := 0
	for _, change := range ordered {
		kind := int16(change.Change)
		if delta.Baseline {
			kind = int16(changes.ChangeBaseline)
		}
		fields, marshalErr := json.Marshal(orEmptyFields(change.Fields))
		if marshalErr != nil {
			return changes.Recorded{}, fmt.Errorf("encoding field changes: %w", marshalErr)
		}
		count, execErr := queries.RecordRelayChangeEvent(ctx, dbgen.RecordRelayChangeEventParams{
			OrgID:            organization,
			IntegrationID:    delta.IntegrationID,
			Namespace:        change.Namespace,
			ObjectKind:       int16(change.Kind),
			ObjectName:       change.Name,
			ObjectUid:        change.UID,
			ObservedRevision: change.ObservedRevision,
			ChangeKind:       kind,
			ObservedAt:       delta.ObservedAt,
			Fields:           fields,
		})
		if execErr != nil {
			return changes.Recorded{}, fmt.Errorf("recording a change event: %w", execErr)
		}
		inserted += int(count)
	}

	if err = advanceChangeScope(
		ctx, queries, organization, delta, inserted,
	); err != nil {
		return changes.Recorded{}, err
	}

	if err = transaction.Commit(ctx); err != nil {
		return changes.Recorded{}, fmt.Errorf("committing a change delta: %w", err)
	}
	return changes.Recorded{Inserted: inserted}, nil
}

func advanceChangeScope(ctx context.Context, queries *dbgen.Queries, organization uuid.UUID, delta changes.Delta, inserted int) error {
	at := pgtype.Timestamptz{Time: delta.ObservedAt, Valid: true}
	var err error
	if delta.Baseline {
		err = queries.AdvanceRelayInventoryBaseline(ctx, dbgen.AdvanceRelayInventoryBaselineParams{
			OrgID:          organization,
			IntegrationID:  delta.IntegrationID,
			ObservedAt:     at,
			Inserted:       int64(inserted),
			PolicyRevision: delta.PolicyRevision,
		})
	} else {
		err = queries.AdvanceRelayInventoryDelta(ctx, dbgen.AdvanceRelayInventoryDeltaParams{
			OrgID: organization, IntegrationID: delta.IntegrationID, ObservedAt: at,
		})
	}
	if err != nil {
		return fmt.Errorf("advancing the scope's coverage: %w", err)
	}
	return nil
}

func (p *Database) RecordInventoryFreshness(
	ctx context.Context, organization uuid.UUID,
	registrationID uuid.UUID, stamps []changes.Freshness,
) error {
	if len(stamps) == 0 {
		return nil
	}
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return err
	}
	for _, stamp := range stamps {
		var confirmed pgtype.Timestamptz
		if stamp.CompletedAt != nil && !stamp.Faulted {
			confirmed = pgtype.Timestamptz{Time: *stamp.CompletedAt, Valid: true}
		}
		if err := p.queries.RecordRelayInventoryFreshness(ctx, dbgen.RecordRelayInventoryFreshnessParams{
			OrgID:          organization,
			IntegrationID:  stamp.IntegrationID,
			RegistrationID: registrationID,
			ConfirmedAt:    confirmed,
			Faulted:        stamp.Faulted,
			Truncated:      stamp.Truncated,
		}); err != nil {
			return fmt.Errorf("recording inventory freshness: %w", err)
		}
	}
	return nil
}

func (p *Database) PruneChangesBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	count, err := p.queries.PruneRelayInventoryChanges(ctx, dbgen.PruneRelayInventoryChangesParams{
		BeforeAt: pgtype.Timestamptz{Time: before, Valid: true}, RowLimit: int64(limit),
	})
	if err != nil {
		return 0, fmt.Errorf("pruning the changes: %w", err)
	}
	return count, nil
}

func compareChanges(a, b changes.Change) int {
	if byUID := strings.Compare(a.UID, b.UID); byUID != 0 {
		return byUID
	}
	return strings.Compare(a.ObservedRevision, b.ObservedRevision)
}

func orEmptyFields(fields []changes.FieldChange) []changes.FieldChange {
	if fields == nil {
		return []changes.FieldChange{}
	}
	return fields
}

func (p *Database) WorkloadInventory(
	ctx context.Context, organization uuid.UUID, limit int,
) ([]string, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return nil, err
	}
	rows, err := p.queries.ListWorkloadInventory(ctx, dbgen.ListWorkloadInventoryParams{
		OrgID:       organization,
		Deployment:  int16(changes.KindDeployment),
		StatefulSet: int16(changes.KindStatefulSet),
		DaemonSet:   int16(changes.KindDaemonSet),
		DeletedKind: int16(changes.ChangeDeleted),
		RowLimit:    int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("reading the workload inventory: %w", err)
	}

	var digest []string
	for _, row := range rows {
		if err := checkFiniteTimestamps(row.CoveredSince, row.LastConfirmedAt); err != nil {
			return nil, fmt.Errorf("reading a workload identity: %w", err)
		}
		var coveredSince, lastConfirmed *time.Time
		if row.CoveredSince.Valid {
			coveredSince = &row.CoveredSince.Time
		}
		if row.LastConfirmedAt.Valid {
			lastConfirmed = &row.LastConfirmedAt.Time
		}
		digest = append(digest, "integration "+row.WorkloadIntegrationID.String()+" "+
			inventoryCoverage(coveredSince, lastConfirmed, row.Faulted, row.Truncated)+" "+
			row.Namespace+"/"+changes.ObjectKind(row.ObjectKind).String()+" "+row.ObjectName)
	}
	return digest, nil
}

func inventoryCoverage(
	coveredSince, lastConfirmed *time.Time, faulted, truncated bool,
) string {
	var parts []string
	switch {
	case faulted:
		parts = append(parts, "coverage faulted")
	case coveredSince != nil:
		parts = append(parts, "covered since "+coveredSince.UTC().Format(time.RFC3339))
	default:
		parts = append(parts, "coverage unknown")
	}
	if lastConfirmed != nil {
		parts = append(parts, "last confirmed "+lastConfirmed.UTC().Format(time.RFC3339))
	}
	if truncated {
		parts = append(parts, "truncated")
	}
	return strings.Join(parts, " ")
}
