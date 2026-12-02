package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	dbgen2 "github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"

	"github.com/open-cluster/oc-control-plane/internal/alertevent"
)

type Delivery struct {
	Integration uuid.UUID
	alertevent.AlertDelivery
}

var ErrDeliveryIdentityConflict = errors.New("delivery identity conflicts with accepted content")

type DeliveryOutcome struct {
	Duplicate       bool
	Recorded        int
	IncidentsOpened int
	IncidentsJoined int
}

func (p *Database) RecordDelivery(
	ctx context.Context, organization uuid.UUID, delivery Delivery, policy AlertAdmissionPolicy,
) (DeliveryOutcome, error) {
	// Delivery facts and Incident changes commit together. When AI admission is enabled,
	// automatic Investigations join the same transaction.
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return DeliveryOutcome{}, err
	}

	transaction, err := pool.Begin(ctx)
	if err != nil {
		return DeliveryOutcome{}, fmt.Errorf("beginning delivery: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()
	queries := p.queries.WithTx(transaction)
	if err := p.lockActiveIntegration(ctx, transaction, organization, delivery.Integration); err != nil {
		return DeliveryOutcome{}, err
	}

	claimed, err := claimDelivery(ctx, queries, organization, delivery)
	if err != nil {
		return DeliveryOutcome{}, err
	}
	if !claimed {
		return DeliveryOutcome{Duplicate: true}, nil
	}

	var grouping DeliveryOutcome
	var openedIncidents []uuid.UUID
	// Fixed lock order prevents concurrent deliveries of the same alerts from deadlocking.
	ordered := slices.SortedFunc(slices.Values(delivery.AlertEvents), compareAlertEvents)
	for _, alertEvent := range ordered {
		alertEventID, inserted, upsertErr := upsertAlertEvent(
			ctx, queries, organization, delivery, alertEvent)
		if upsertErr != nil {
			return DeliveryOutcome{}, upsertErr
		}
		if alertEventID == uuid.Nil {
			continue
		}
		if inserted {
			if alertEvent.Status == alertevent.AlertEventResolved {
				continue
			}
			incidentID, opened, groupErr := groupAlertEvent(
				ctx, queries, organization, delivery, alertEvent, alertEventID)
			if groupErr != nil {
				return DeliveryOutcome{}, groupErr
			}
			if opened {
				grouping.IncidentsOpened++
				openedIncidents = append(openedIncidents, incidentID)
			} else {
				grouping.IncidentsJoined++
			}
			continue
		}
		if err = regroupUpdatedAlertEvent(ctx, queries, organization, alertEventID); err != nil {
			return DeliveryOutcome{}, err
		}
	}
	if err := openAlertInvestigations(ctx, queries, organization, openedIncidents, policy); err != nil {
		return DeliveryOutcome{}, err
	}
	if err = transaction.Commit(ctx); err != nil {
		return DeliveryOutcome{}, fmt.Errorf("committing delivery: %w", err)
	}
	grouping.Recorded = len(delivery.AlertEvents)
	return grouping, nil
}

func compareAlertEvents(a, b alertevent.AlertEvent) int {
	if byKey := strings.Compare(a.SourceKey, b.SourceKey); byKey != 0 {
		return byKey
	}
	return a.StartedAt.Compare(b.StartedAt)
}

func claimDelivery(ctx context.Context, queries *dbgen2.Queries, organization uuid.UUID, delivery Delivery) (bool, error) {
	providerIdentity := delivery.ProviderIdentity
	if providerIdentity == "" {
		providerIdentity = fmt.Sprintf("%x", delivery.ContentDigest)
	}
	claimed, err := queries.ClaimWebhookDelivery(ctx, dbgen2.ClaimWebhookDeliveryParams{
		DeliveryID: uuid.New(), OrgID: organization, IntegrationID: delivery.Integration,
		ContentDigest: delivery.ContentDigest, ProviderIdentity: providerIdentity,
		LifecyclePhase: string(delivery.LifecyclePhase), Truncated: int64(delivery.Truncated),
	})
	if err != nil {
		return false, fmt.Errorf("recording delivery: %w", err)
	}
	if claimed == 1 {
		return true, nil
	}
	digest, err := queries.AcceptedWebhookContent(ctx, dbgen2.AcceptedWebhookContentParams{
		OrgID: organization, IntegrationID: delivery.Integration, ProviderIdentity: providerIdentity,
		LifecyclePhase: string(delivery.LifecyclePhase),
	})
	if err != nil {
		return false, fmt.Errorf("reading accepted delivery identity: %w", err)
	}
	if !slices.Equal(digest, delivery.ContentDigest) {
		return false, ErrDeliveryIdentityConflict
	}
	return false, nil
}

func upsertAlertEvent(
	ctx context.Context, queries *dbgen2.Queries, organization uuid.UUID,
	delivery Delivery, alertEvent alertevent.AlertEvent,
) (uuid.UUID, bool, error) {
	// Webhooks are unordered: a late firing must not overwrite a resolution and reopen its Incident.
	labels, err := json.Marshal(alertEvent.Labels)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("encoding alert_event labels: %w", err)
	}
	annotations := []byte("{}")
	if len(alertEvent.Annotations) > 0 {
		if annotations, err = json.Marshal(alertEvent.Annotations); err != nil {
			return uuid.Nil, false, fmt.Errorf("encoding alert_event annotations: %w", err)
		}
	}

	row, err := queries.UpsertAlertEvent(ctx, dbgen2.UpsertAlertEventParams{
		AlertEventID: uuid.New(), OrgID: organization, IntegrationID: delivery.Integration,
		SourceKey: alertEvent.SourceKey, Status: int16(alertEvent.Status), Title: alertEvent.Title,
		Summary: alertEvent.Summary, Labels: labels, Annotations: annotations, GeneratorUrl: alertEvent.GeneratorURL,
		StartedAt:  alertEvent.StartedAt,
		ResolvedAt: pgtype.Timestamptz{Time: alertEvent.ResolvedAt, Valid: alertEvent.Status == alertevent.AlertEventResolved},
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("recording alert_event: %w", err)
	}
	return row.AlertEventID, row.Inserted, nil
}

func regroupUpdatedAlertEvent(
	ctx context.Context, queries *dbgen2.Queries,
	organization uuid.UUID, alertEventID uuid.UUID,
) error {
	row, err := queries.AlertEventIncident(ctx, dbgen2.AlertEventIncidentParams{
		OrgID: organization, AlertEventID: alertEventID,
	})
	if err != nil {
		return fmt.Errorf("reading an Alert Event's Incident: %w", err)
	}
	if !row.Valid {
		return nil
	}
	return refreshIncident(ctx, queries, organization, uuid.UUID(row.Bytes))
}

type AlertAdmissionPolicy struct {
	AgentAvailable bool
	WindowLead     time.Duration
	MaximumPending int
}

type AlertCapacityError struct{}

func (AlertCapacityError) Error() string { return "pending Investigation capacity exhausted" }

type AlertBatchTooLargeError struct{}

func (AlertBatchTooLargeError) Error() string {
	return "alert batch exceeds pending Investigation limit"
}

func openAlertInvestigations(
	ctx context.Context, queries *dbgen2.Queries, organization uuid.UUID,
	incidents []uuid.UUID, policy AlertAdmissionPolicy,
) error {
	if len(incidents) == 0 || !policy.AgentAvailable {
		return nil
	}
	if policy.MaximumPending > 0 && len(incidents) > policy.MaximumPending {
		return AlertBatchTooLargeError{}
	}
	if err := reserveWaitingInvestigations(ctx, queries, organization, policy.MaximumPending, len(incidents)); err != nil {
		if errors.Is(err, ErrInvestigationCapacity) {
			return AlertCapacityError{}
		}
		return err
	}
	err := queries.OpenAutomaticInvestigations(ctx, dbgen2.OpenAutomaticInvestigationsParams{
		OrgID: organization, IncidentIds: incidents, WindowLeadMicros: policy.WindowLead.Microseconds(),
	})
	if err != nil {
		return fmt.Errorf("opening automatic Incident Investigations: %w", err)
	}
	return nil
}
