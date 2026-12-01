package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/alertevent"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/incident"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

func groupAlertEvent(
	ctx context.Context, queries *dbgen.Queries, organization uuid.UUID,
	delivery Delivery, alertEvent alertevent.AlertEvent, alertEventID uuid.UUID,
) (uuid.UUID, bool, error) {
	key, basis := alertEvent.GroupingKey, incident.BasisSourceGrouping
	if key == "" {
		key, basis = alertEvent.SourceKey, incident.BasisUngrouped
	}
	row, err := queries.OpenIncident(ctx, dbgen.OpenIncidentParams{
		IncidentID: uuid.New(), OrgID: organization, IntegrationID: delivery.Integration,
		GroupingKey: key, GroupingBasis: int16(basis), Title: alertEvent.Title, StartedAt: alertEvent.StartedAt,
	})
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("opening an Incident: %w", err)
	}
	if err := queries.LinkAlertEventToIncident(ctx, dbgen.LinkAlertEventToIncidentParams{
		OrgID: organization, IncidentID: row.IncidentID, AlertEventID: alertEventID,
	}); err != nil {
		return uuid.Nil, false, fmt.Errorf("grouping an Alert Event: %w", err)
	}
	return row.IncidentID, row.Opened, refreshIncident(ctx, queries, organization, row.IncidentID)
}

func refreshIncident(ctx context.Context, queries *dbgen.Queries, organization, incidentID uuid.UUID) error {
	if err := queries.RefreshIncident(ctx, dbgen.RefreshIncidentParams{
		OrgID: organization, IncidentID: incidentID,
	}); err != nil {
		return fmt.Errorf("recomputing an Incident: %w", err)
	}
	return nil
}

const incidentColumns = `incident_id, integration_id,
		       (SELECT name FROM integration i
		         WHERE i.integration_id = e.integration_id
		           AND i.org_id = e.org_id) AS integration_name,
		       grouping_key, grouping_basis, title,
		       status, first_seen_at, last_seen_at, resolved_at, ` +
	incidentAlertEventCount + ` AS alert_event_count,
		       superseded_by, superseded_at, supersede_reason, created_at, updated_at`

const incidentAlertEventCount = `(SELECT count(*)::integer FROM alert_event a
		         WHERE a.org_id = e.org_id
		           AND a.incident_id = e.incident_id)`

func (p *Database) QueryIncidents(
	ctx context.Context, organization uuid.UUID, query incident.Query,
) (incident.Page, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return incident.Page{}, err
	}

	order, known := incidentOrderings[query.Sort]
	if !known {
		return incident.Page{}, fmt.Errorf("incident listing cannot order by %q", query.Sort)
	}
	scope := sortScope(query.Sort, query.Descending)
	cursorValue, cursorID, err := decodeSortCursor(query.Cursor, scope)
	if err != nil {
		return incident.Page{}, incident.ErrBadCursor
	}

	arguments := []any{organization}
	where := []string{"org_id = $1"}
	add := func(clause string, value any) {
		arguments = append(arguments, value)
		where = append(where, fmt.Sprintf(clause, len(arguments)))
	}
	if query.Integration != nil {
		add("integration_id = $%d", *query.Integration)
	}
	if query.Status != 0 {
		add("status = $%d", int16(query.Status))
	}
	if query.Search != "" {
		arguments = append(arguments, "%"+strings.ToLower(query.Search)+"%")
		where = append(where, fmt.Sprintf(
			"(lower(title) LIKE $%d OR lower(grouping_key) LIKE $%d)",
			len(arguments), len(arguments)))
	}

	direction, comparison := "ASC", ">"
	if query.Descending {
		direction, comparison = "DESC", "<"
	}
	if cursorID != nil {
		arguments = append(arguments, cursorValue, *cursorID)
		where = append(where, fmt.Sprintf("(%s, incident_id) %s ($%d::%s, $%d)",
			order.column, comparison, len(arguments)-1, order.cast, len(arguments)))
	}

	limit := pageLimit(query.Limit)
	arguments = append(arguments, limit+1)

	rows, err := pool.Query(ctx, fmt.Sprintf(`
		SELECT `+incidentColumns+`
		  FROM incident e
		 WHERE %s
		 ORDER BY %s %s, incident_id %s
		 LIMIT $%d`,
		strings.Join(where, " AND "), order.column, direction, direction, len(arguments)),
		arguments...)
	if err != nil {
		return incident.Page{}, fmt.Errorf("reading incident incidents: %w", err)
	}
	defer rows.Close()

	var page incident.Page
	for rows.Next() {
		item, scanErr := scanIncident(rows, organization)
		if scanErr != nil {
			return incident.Page{}, scanErr
		}
		if len(page.Incidents) == limit {
			last := page.Incidents[len(page.Incidents)-1]
			page.Next = encodeSortCursor(scope, order.render(last), last.ID)
			break
		}
		page.Incidents = append(page.Incidents, item)
	}
	if err = rows.Err(); err != nil {
		return incident.Page{}, fmt.Errorf("reading incident incidents: %w", err)
	}
	return page, nil
}

var incidentOrderings = map[string]struct {
	column string
	cast   string
	render func(incident.Incident) string
}{
	"lastSeenAt": {"last_seen_at", "timestamptz", func(e incident.Incident) string {
		return e.LastSeenAt.UTC().Format(time.RFC3339Nano)
	}},
	"firstSeenAt": {"first_seen_at", "timestamptz", func(e incident.Incident) string {
		return e.FirstSeenAt.UTC().Format(time.RFC3339Nano)
	}},
	"title": {"title", "text", func(e incident.Incident) string { return e.Title }},
	"alertEventCount": {incidentAlertEventCount, "integer", func(e incident.Incident) string {
		return fmt.Sprintf("%d", e.AlertEventCount)
	}},
}

func (p *Database) Incident(ctx context.Context, organization, id uuid.UUID) (incident.Incident, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return incident.Incident{}, err
	}
	return findIncident(ctx, p.queries, organization, id)
}

func findIncident(ctx context.Context, queries *dbgen.Queries, organization, id uuid.UUID) (incident.Incident, error) {
	row, err := queries.FindIncident(ctx, dbgen.FindIncidentParams{OrgID: organization, IncidentID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return incident.Incident{}, incident.ErrUnknown
	}
	if err != nil {
		return incident.Incident{}, fmt.Errorf("reading an Incident: %w", err)
	}
	return incidentFromRow(row.Incident, row.IntegrationName, row.AlertEventCount)
}

func (p *Database) IncidentAlertEvents(
	ctx context.Context, organization uuid.UUID,
	id uuid.UUID, page incident.AlertEventPage,
) (incident.AlertEventList, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return incident.AlertEventList{}, err
	}
	exists, err := p.queries.IncidentExists(ctx, dbgen.IncidentExistsParams{OrgID: organization, IncidentID: id})
	if err != nil {
		return incident.AlertEventList{}, fmt.Errorf("reading an Incident: %w", err)
	}
	if !exists {
		return incident.AlertEventList{}, incident.ErrUnknown
	}
	after, afterID, err := decodeCursor(page.After, "startedAt")
	if err != nil {
		return incident.AlertEventList{}, incident.ErrBadCursor
	}

	limit := pageLimit(page.Limit)
	params := dbgen.ListIncidentAlertEventsParams{OrgID: organization, IncidentID: id, PageSize: int32(limit + 1)}
	if after != nil {
		params.AfterTime = pgtype.Timestamptz{Time: *after, Valid: true}
		params.AfterID = pgtype.UUID{Bytes: *afterID, Valid: true}
	}
	rows, err := p.queries.ListIncidentAlertEvents(ctx, params)
	if err != nil {
		return incident.AlertEventList{}, fmt.Errorf("reading an Incident's Alert Events: %w", err)
	}
	var list incident.AlertEventList
	if len(rows) > limit {
		last := rows[limit-1]
		list.Next = encodeCursor("startedAt", last.StartedAt, last.AlertEventID)
	}
	for _, row := range rows {
		if err := checkFiniteTimestamps(row.ResolvedAt); err != nil {
			return incident.AlertEventList{}, fmt.Errorf("reading Alert Event resolution time: %w", err)
		}
		event := incident.AlertEvent{
			ID: row.AlertEventID, Title: row.Title, Summary: row.Summary,
			Firing:    alertevent.AlertEventStatus(row.Status) == alertevent.AlertEventFiring,
			StartedAt: row.StartedAt, ResolvedAt: row.ResolvedAt.Time, ReceivedAt: row.ReceivedAt,
		}
		if err := json.Unmarshal(row.Labels, &event.Labels); err != nil {
			return incident.AlertEventList{}, fmt.Errorf("decoding Alert Event labels: %w", err)
		}
		// The extra row establishes the cursor but is excluded from the page.
		if len(list.AlertEvents) == limit {
			break
		}
		list.AlertEvents = append(list.AlertEvents, event)
	}
	return list, nil
}

func (p *Database) MergeIncidents(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	merge incident.Merge,
) (incident.Incident, error) {
	if err := merge.Validate(); err != nil {
		return incident.Incident{}, fmt.Errorf("%w: %s", incident.ErrMerge, err.Error())
	}
	if principal.Organization() != organization {
		return incident.Incident{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return incident.Incident{}, err
	}
	var result incident.Incident
	err = pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		queries := p.queries.WithTx(transaction)
		absorbed, err := lockIncidentForMerge(ctx, queries, organization, merge.Absorbed)
		if err != nil {
			return err
		}
		surviving, err := lockIncidentForMerge(ctx, queries, organization, merge.Into)
		if err != nil {
			return err
		}
		if err = mergeable(absorbed, surviving); err != nil {
			return err
		}

		if err := queries.SupersedeIncident(ctx, dbgen.SupersedeIncidentParams{
			OrgID: organization, IncidentID: absorbed.IncidentID,
			SupersededBy: surviving.IncidentID, SupersedeReason: merge.Reason,
		}); err != nil {
			return fmt.Errorf("merging Incidents: %w", err)
		}

		after, err := findIncident(ctx, queries, organization, surviving.IncidentID)
		if err != nil {
			return err
		}
		result = after
		return recordMutationAudit(ctx, queries, principal, audit.ActionIncidentMerge,
			audit.Target{Kind: audit.TargetIncident, ID: absorbed.IncidentID.String()}, audit.Detail{
				"mergedInto": surviving.IncidentID.String(),
				"reason":     merge.Reason,
			})
	})
	if err != nil {
		return incident.Incident{}, err
	}
	return result, nil
}

func mergeable(absorbed, surviving dbgen.LockIncidentForMergeRow) error {
	switch {
	case absorbed.SupersededBy.Valid:
		return fmt.Errorf("%w: %s has already been merged into %s",
			incident.ErrMerge, absorbed.IncidentID, uuid.UUID(absorbed.SupersededBy.Bytes))
	case surviving.SupersededBy.Valid:
		return fmt.Errorf("%w: %s has itself been merged into %s; merge into that one instead",
			incident.ErrMerge, surviving.IncidentID, uuid.UUID(surviving.SupersededBy.Bytes))
	default:
		return nil
	}
}

func lockIncidentForMerge(ctx context.Context, queries *dbgen.Queries, organization, id uuid.UUID) (dbgen.LockIncidentForMergeRow, error) {
	row, err := queries.LockIncidentForMerge(ctx, dbgen.LockIncidentForMergeParams{OrgID: organization, IncidentID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return dbgen.LockIncidentForMergeRow{}, incident.ErrUnknown
	}
	if err != nil {
		return dbgen.LockIncidentForMergeRow{}, fmt.Errorf("locking an Incident: %w", err)
	}
	return row, nil
}

func scanIncident(rows pgx.Rows, organization uuid.UUID) (incident.Incident, error) {
	row := dbgen.Incident{OrgID: organization}
	var integrationName pgtype.Text
	var alertEventCount int32
	if err := rows.Scan(&row.IncidentID, &row.IntegrationID, &integrationName,
		&row.GroupingKey, &row.GroupingBasis, &row.Title, &row.Status, &row.FirstSeenAt,
		&row.LastSeenAt, &row.ResolvedAt, &alertEventCount,
		&row.SupersededBy, &row.SupersededAt, &row.SupersedeReason,
		&row.CreatedAt, &row.UpdatedAt); err != nil {
		return incident.Incident{}, fmt.Errorf("scanning an Incident: %w", err)
	}
	return incidentFromRow(row, integrationName.String, alertEventCount)
}

func incidentFromRow(row dbgen.Incident, integrationName string, alertEventCount int32) (incident.Incident, error) {
	if err := checkFiniteTimestamps(row.ResolvedAt, row.SupersededAt); err != nil {
		return incident.Incident{}, fmt.Errorf("reading Incident lifecycle times: %w", err)
	}
	found := incident.Incident{
		ID: row.IncidentID, Organization: row.OrgID.String(), Integration: row.IntegrationID,
		IntegrationName: integrationName, GroupingKey: row.GroupingKey, Basis: incident.Basis(row.GroupingBasis),
		Title: row.Title, Status: incident.Status(row.Status), FirstSeenAt: row.FirstSeenAt,
		LastSeenAt: row.LastSeenAt, ResolvedAt: row.ResolvedAt.Time, AlertEventCount: int(alertEventCount),
		SupersededAt: row.SupersededAt.Time, SupersedeReason: row.SupersedeReason,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
	if row.SupersededBy.Valid {
		id := uuid.UUID(row.SupersededBy.Bytes)
		found.SupersededBy = &id
	}
	return found, nil
}
