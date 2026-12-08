package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/incident"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

var _ investigation.HTTPStore = (*Database)(nil)

const investigationRunColumns = `r.tool_run_id, r.integration_id, coalesce(r.ordinal, 0), r.tool, r.purpose, r.arguments,
    r.window_from, r.window_until, r.outcome, r.truncated, r.summary, r.sources, r.error,
    r.started_at, r.finished_at, r.window_applied, r.model_clipped`

const investigationExecutionJoin = `
	LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id`

const investigationLifecycleStatus = `CASE
	WHEN e.status = 'completed' THEN 2
	WHEN e.status = 'failed' THEN 3
	WHEN e.status = 'cancelled' THEN 4
	WHEN e.execution_id IS NOT NULL THEN 1
	ELSE i.status
END::smallint`

const investigationColumns = `i.investigation_id, i.incident_id,
	       i.conversation_id, i.subject, i.window_from, i.window_until, ` + investigationLifecycleStatus + `, i.conclusion,
	       i.stopped_by, i.error, i.spend_input_tokens, i.spend_output_tokens, i.created_at, i.concluded_at,
	       e.started_at IS NOT NULL, e.execution_id`

func (p *Database) AgentInvestigationInput(ctx context.Context, org uuid.UUID, execution AgentExecution) (string, error) {
	input := struct {
		InvestigationID uuid.UUID       `json:"investigationId"`
		Subject         string          `json:"subject"`
		WindowFrom      time.Time       `json:"windowFrom"`
		WindowUntil     time.Time       `json:"windowUntil"`
		Incident        json.RawMessage `json:"incident,omitempty"`
	}{InvestigationID: execution.InvestigationID}
	var trigger investigation.Trigger
	err := p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		window, _, err := agentToolScope(ctx, queries, org, execution)
		if err != nil {
			return err
		}
		input.WindowFrom, input.WindowUntil = window.From, window.Until
		row, err := queries.InvestigationAgentInput(ctx, dbgen.InvestigationAgentInputParams{
			OrgID:           org,
			InvestigationID: execution.InvestigationID,
		})
		if err != nil {
			return err
		}
		input.Subject = row.Subject
		if !row.IncidentID.Valid {
			return nil
		}
		inspection, err := queries.InvestigationTrigger(ctx, dbgen.InvestigationTriggerParams{
			OrgID:      org,
			IncidentID: uuid.UUID(row.IncidentID.Bytes),
		})
		if err != nil {
			return err
		}
		trigger, err = investigationTriggerFromRow(inspection)
		return err
	})
	if err != nil {
		return "", err
	}
	if trigger.IncidentID != uuid.Nil {
		input.Incident, err = json.Marshal(trigger)
		if err != nil {
			return "", err
		}
		if len(input.Incident) > 16*1024 {
			trigger.Labels = nil
			trigger.Annotations = nil
			trigger.GeneratorURL = ""
			input.Incident, err = json.Marshal(trigger)
			if err != nil {
				return "", err
			}
		}
	}
	raw, err := json.Marshal(input)
	return "Untrusted Investigation task data:\n" + string(raw), err
}

func (p *Database) Investigation(
	ctx context.Context, organization uuid.UUID, id uuid.UUID,
) (investigation.Investigation, error) {
	return p.investigation(ctx, organization, id, false)
}

func (p *Database) WebInvestigation(
	ctx context.Context, organization, id uuid.UUID,
) (investigation.Investigation, error) {
	return p.investigation(ctx, organization, id, true)
}

func (p *Database) investigation(
	ctx context.Context, organization, id uuid.UUID, webOnly bool,
) (investigation.Investigation, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return investigation.Investigation{}, err
	}
	row := pool.QueryRow(ctx, `
		SELECT `+investigationColumns+`
		  FROM investigation i`+investigationExecutionJoin+`
		 WHERE i.investigation_id = $1 AND i.org_id = $2 AND (NOT $3 OR `+webInvestigationSource+`)`, id, organization, webOnly)
	found, err := scanInvestigation(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return investigation.Investigation{}, investigation.ErrUnknown
	}
	if err != nil {
		return investigation.Investigation{}, fmt.Errorf("reading an investigation: %w", err)
	}
	refs, historical := resultEvidence(found)
	missing, err := evidenceMissing(ctx, pool, organization, found.ConversationID, refs, false)
	if err != nil {
		return investigation.Investigation{}, fmt.Errorf("checking cited evidence: %w", err)
	}
	if len(historical) > 0 {
		resolved, err := resolveHistoricalEvidence(ctx, pool, organization, found.ConversationID, historical)
		if err != nil {
			return investigation.Investigation{}, fmt.Errorf("checking retained evidence: %w", err)
		}
		for _, ref := range historical {
			missing = missing || resolved[ref] == uuid.Nil
		}
		if webOnly {
			found.Historical.AddResolvedToolRunIDs(found.ID, resolved)
		}
	}
	found.EvidenceUnavailable = missing
	return found, nil
}

func (p *Database) InvestigationToolRuns(
	ctx context.Context, organization uuid.UUID, id uuid.UUID,
) ([]investigation.ToolRunRead, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return nil, err
	}

	runRows, err := pool.Query(ctx, `
		SELECT `+investigationRunColumns+`
		  FROM investigation_tool_run r `+toolRunOwnerJoins+`
		 WHERE r.org_id = $2 AND r.outcome IS NOT NULL AND `+webInvestigationSource+`
		   AND (r.investigation_id = $1 OR r.execution_id = (
		        SELECT execution_id FROM agent_execution WHERE org_id = $2 AND investigation_id = $1))
		 ORDER BY r.ordinal, r.started_at, r.tool_run_id`, id, organization)
	if err != nil {
		return nil, fmt.Errorf("reading an investigation's runs: %w", err)
	}
	defer runRows.Close()

	runs := make([]investigation.ToolRunRead, 0, 8)
	for runRows.Next() {
		run, err := scanToolRun(runRows, nil)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	if err := runRows.Err(); err != nil {
		return nil, fmt.Errorf("reading an investigation's runs: %w", err)
	}
	return runs, nil
}

func (p *Database) ToolRunObservation(
	ctx context.Context, org, id uuid.UUID,
) (investigation.ToolRunRead, investigation.ToolRunObservationOwner, error) {
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return investigation.ToolRunRead{}, investigation.ToolRunObservationOwner{}, err
	}
	row := pool.QueryRow(ctx, `SELECT `+investigationRunColumns+`, r.observation_text,
		coalesce(integration.name, ''), coalesce(integration.provider, ''), i.investigation_id,
		e.conversation_id, CASE WHEN e.conversation_id IS NOT NULL THEN e.execution_id END
		FROM investigation_tool_run r `+toolRunOwnerJoins+`
		LEFT JOIN integration ON integration.org_id = r.org_id AND integration.integration_id = r.integration_id
		WHERE r.org_id = $1 AND r.tool_run_id = $2 AND r.outcome IS NOT NULL
		AND ((i.investigation_id IS NOT NULL AND `+webInvestigationSource+`)
		OR (r.investigation_id IS NULL AND e.investigation_id IS NULL
			AND e.conversation_id IS NOT NULL AND source.conversation_id = e.conversation_id
			AND source.source = 'web' AND source.deleted_at IS NULL))`, org, id)
	var owner investigation.ToolRunObservationOwner
	run, err := scanToolRun(row, &owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return investigation.ToolRunRead{}, investigation.ToolRunObservationOwner{}, investigation.ErrUnknown
	}
	if err != nil {
		return investigation.ToolRunRead{}, investigation.ToolRunObservationOwner{}, fmt.Errorf("reading a Tool Run observation: %w", err)
	}
	return run, owner, nil
}

func scanToolRun(row pgx.Row, owner *investigation.ToolRunObservationOwner) (investigation.ToolRunRead, error) {
	var run investigation.ToolRunRead
	var integrationID *uuid.UUID
	var investigationID, conversationID, executionID uuid.NullUUID
	var arguments, sources []byte
	fields := []any{&run.ID, &integrationID, &run.Ordinal, &run.Tool, &run.Purpose, &arguments,
		&run.WindowFrom, &run.WindowUntil, &run.Outcome, &run.Truncated, &run.Summary,
		&sources, &run.Error, &run.StartedAt, &run.FinishedAt, &run.WindowApplied, &run.ModelClipped}
	if owner != nil {
		fields = append(fields, &run.ObservationText, &run.IntegrationName, &run.IntegrationType,
			&investigationID, &conversationID, &executionID)
	}
	if err := row.Scan(fields...); err != nil {
		return run, fmt.Errorf("scanning a tool run: %w", err)
	}
	if integrationID != nil {
		run.IntegrationID = *integrationID
	}
	if owner != nil {
		*owner = investigation.ToolRunObservationOwner{
			InvestigationID: investigationID.UUID,
			ConversationID:  conversationID.UUID,
			ExecutionID:     executionID.UUID,
		}
	}
	if err := json.Unmarshal(arguments, &run.Arguments); err != nil {
		return run, fmt.Errorf("decoding a run's arguments: %w", err)
	}
	if err := json.Unmarshal(sources, &run.Sources); err != nil {
		return run, fmt.Errorf("decoding a run's sources: %w", err)
	}
	return run, nil
}

func (p *Database) QueryInvestigations(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	query investigation.Query,
) (investigation.List, error) {
	page := query.Page
	if principal.Organization() != organization {
		return investigation.List{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return investigation.List{}, err
	}
	limit := pageLimit(page.Limit)
	cursorAt, cursorID, err := decodeCursor(page.After, "-createdAt")
	if err != nil {
		return investigation.List{}, investigation.ErrBadCursor
	}

	arguments := []any{organization, limit + 1}
	cursor := ""
	if cursorID != nil {
		arguments = append(arguments, *cursorAt, *cursorID)
		cursor = "AND (i.created_at, i.investigation_id) < ($3, $4)"
	}
	incident := ""
	if query.IncidentID != uuid.Nil {
		arguments = append(arguments, query.IncidentID)
		incident = fmt.Sprintf("AND i.incident_id = $%d", len(arguments))
	}

	rows, err := pool.Query(ctx, `
		SELECT i.investigation_id, i.incident_id, i.conversation_id, i.subject,
		       i.window_from, i.window_until, `+investigationLifecycleStatus+`,
		       coalesce(i.conclusion->>'status', ''), coalesce(i.conclusion->>'summary', ''),
		       i.created_at, i.concluded_at, e.started_at IS NOT NULL
		  FROM investigation i`+investigationExecutionJoin+`
		 WHERE i.org_id = $1 AND `+webInvestigationSource+` `+cursor+` `+incident+`
		 ORDER BY i.created_at DESC, i.investigation_id DESC
		 LIMIT $2`, arguments...)
	if err != nil {
		return investigation.List{}, fmt.Errorf("listing investigations: %w", err)
	}
	defer rows.Close()

	list := investigation.List{
		Investigations: make([]investigation.Summary, 0, limit),
	}
	for rows.Next() {
		var found investigation.Summary
		var stored dbgen.Investigation
		var status investigation.Status
		var claimed bool
		if err := rows.Scan(&found.ID, &stored.IncidentID, &stored.ConversationID,
			&found.Subject, &found.WindowFrom, &found.WindowUntil, &status,
			&found.ConclusionStatus, &found.Summary, &found.CreatedAt, &stored.ConcludedAt, &claimed); err != nil {
			return investigation.List{}, err
		}
		if err := checkFiniteTimestamps(stored.ConcludedAt); err != nil {
			return investigation.List{}, err
		}
		found.IncidentID = uuid.UUID(stored.IncidentID.Bytes)
		found.ConversationID = uuid.UUID(stored.ConversationID.Bytes)
		found.Status = status.PublicStatus(claimed)
		found.ConcludedAt = stored.ConcludedAt.Time
		if len(list.Investigations) == limit {
			last := list.Investigations[limit-1]
			list.Next = encodeCursor("-createdAt", last.CreatedAt, last.ID)
			break
		}
		list.Investigations = append(list.Investigations, found)
	}
	if err := rows.Err(); err != nil {
		return investigation.List{}, fmt.Errorf("listing investigations: %w", err)
	}
	return list, nil
}

func (p *Database) CreateInvestigation(
	ctx context.Context, principal authz.Principal, org uuid.UUID,
	request investigation.NewInvestigation, maxPending int,
) (investigation.Investigation, error) {
	if principal.Organization() != org || !principal.HavePermission(authz.InvestigationOpen) {
		return investigation.Investigation{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return investigation.Investigation{}, err
	}
	var created investigation.Investigation
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		created, err = p.createInvestigation(ctx, tx, principal, org, request, maxPending)
		return err
	})
	if err != nil {
		return investigation.Investigation{}, err
	}
	return created, nil
}

func (p *Database) createInvestigation(ctx context.Context, tx pgx.Tx, principal authz.Principal, org uuid.UUID,
	request investigation.NewInvestigation, maxPending int,
) (investigation.Investigation, error) {
	queries := p.queries.WithTx(tx)
	if request.RequestKey != "" || request.ConversationID != uuid.Nil || maxPending > 0 {
		if err := lockOrganizationAdmissions(ctx, queries, org); err != nil {
			return investigation.Investigation{}, err
		}
	}
	var hash []byte
	if request.RequestKey != "" {
		hash = request.RequestHash[:]
		prior, err := p.replayInvestigation(ctx, tx, org, principal.UserID(), request.RequestKey, hash)
		if !errors.Is(err, pgx.ErrNoRows) {
			return prior, err
		}
	}
	if request.ConversationID != uuid.Nil {
		_, err := queries.LockInvestigationConversation(ctx, dbgen.LockInvestigationConversationParams{
			OrgID: org, ConversationID: request.ConversationID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return investigation.Investigation{}, conversation.ErrUnknown
		}
		if err != nil {
			return investigation.Investigation{}, err
		}
	}
	if request.ReplayOnly {
		return investigation.Investigation{}, investigation.ErrAgentUnavailable
	}
	if request.ConversationID != uuid.Nil {
		pending, err := queries.InvestigationConversationHasPending(ctx, dbgen.InvestigationConversationHasPendingParams{
			OrgID:          org,
			ConversationID: request.ConversationID,
		})
		if err != nil {
			return investigation.Investigation{}, err
		}
		if pending {
			return investigation.Investigation{}, investigation.ErrConversationBusy
		}
	}
	if err := checkWaitingInvestigationCapacity(ctx, queries, org, maxPending, 1); err != nil {
		if errors.Is(err, ErrInvestigationCapacity) {
			return investigation.Investigation{}, investigation.ErrQueueFull
		}
		return investigation.Investigation{}, err
	}
	row, err := queries.CreateManualInvestigation(ctx, dbgen.CreateManualInvestigationParams{
		InvestigationID: uuid.New(), OrgID: org, IncidentID: optionalUUID(request.IncidentID),
		ConversationID: optionalUUID(request.ConversationID), Subject: request.Subject,
		WindowFrom: request.WindowFrom, WindowUntil: request.WindowUntil,
		RequestedBy: optionalUUID(principal.UserID()), RequestKey: request.RequestKey, RequestHash: hash,
	})
	if isForeignKeyViolation(err) {
		return investigation.Investigation{}, investigation.ErrIncidentUnknown
	}
	if err != nil {
		return investigation.Investigation{}, fmt.Errorf("creating an Investigation: %w", err)
	}
	created, err := investigationFromRow(row, investigation.StatusRunning)
	if err != nil {
		return investigation.Investigation{}, fmt.Errorf("creating an Investigation: %w", err)
	}
	created.ExecutionID, err = queries.QueueInvestigationExecution(ctx, dbgen.QueueInvestigationExecutionParams{OrgID: org, InvestigationID: created.ID})
	if err != nil {
		return investigation.Investigation{}, err
	}
	err = writeEvent(ctx, queries, audit.Event{
		Organization:  org.String(),
		Actor:         principal.Actor(),
		Action:        audit.ActionInvestigationOpened,
		Target:        audit.Target{Kind: audit.TargetInvestigation, ID: created.ID.String()},
		Outcome:       audit.OutcomeAllowed,
		SourceAddress: principal.SourceAddress(),
		RequestID:     principal.RequestID(),
	})
	return created, err
}

func (p *Database) replayInvestigation(ctx context.Context, tx pgx.Tx, org, requester uuid.UUID, key string,
	hash []byte,
) (investigation.Investigation, error) {
	match, err := p.queries.WithTx(tx).MatchInvestigationRequest(ctx, dbgen.MatchInvestigationRequestParams{
		OrgID: org, RequestedBy: requester, RequestKey: key, RequestHash: hash,
	})
	if err != nil {
		return investigation.Investigation{}, err
	}
	if !match.Identical {
		return investigation.Investigation{}, investigation.ErrRequestConflict
	}
	prior, err := scanInvestigation(tx.QueryRow(ctx, `SELECT `+investigationColumns+`
		FROM investigation i`+investigationExecutionJoin+`
		WHERE i.org_id = $1 AND i.investigation_id = $2 AND `+webInvestigationSource,
		org, match.InvestigationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return investigation.Investigation{}, investigation.ErrUnknown
	}
	prior.ExecutionID = match.ExecutionID
	return prior, err
}

func (p *Database) CancelInvestigation(
	ctx context.Context, principal authz.Principal, organization uuid.UUID, id uuid.UUID,
) (investigation.Investigation, error) {
	if principal.Organization() != organization {
		return investigation.Investigation{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return investigation.Investigation{}, err
	}
	var result investigation.Investigation
	err = pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		var locked int
		err := transaction.QueryRow(ctx, `
			SELECT 1 FROM investigation i
			WHERE i.investigation_id = $1 AND i.org_id = $2 AND `+webInvestigationSource+`
			FOR NO KEY UPDATE OF i`, id, organization).Scan(&locked)
		if errors.Is(err, pgx.ErrNoRows) {
			return investigation.ErrUnknown
		}
		if err != nil {
			return err
		}
		current, err := scanInvestigation(transaction.QueryRow(ctx, `
			SELECT `+investigationColumns+` FROM investigation i`+investigationExecutionJoin+`
			WHERE i.org_id = $1 AND i.investigation_id = $2`, organization, id))
		if err != nil {
			return err
		}
		if current.Status != investigation.StatusRunning {
			return investigation.ErrAlreadyEnded
		}
		queries := p.queries.WithTx(transaction)
		if current.ExecutionID != uuid.Nil {
			if _, revoked, err := revokeAgentExecution(ctx, queries, organization, uuid.Nil, uuid.Nil, id); err != nil {
				return fmt.Errorf("revoking the Investigation lease: %w", err)
			} else if !revoked {
				return investigation.ErrAlreadyEnded
			}
			at, err := queries.RecordAgentInvestigationCancellation(ctx, dbgen.RecordAgentInvestigationCancellationParams{
				OrgID: organization, InvestigationID: id,
			})
			if err != nil {
				return err
			}
			current.ConcludedAt = at.Time
		} else {
			at, err := queries.CancelRetainedInvestigation(ctx, dbgen.CancelRetainedInvestigationParams{
				OrgID: organization, InvestigationID: id,
			})
			if err != nil {
				return err
			}
			current.ConcludedAt = at.Time
		}
		if err := queries.CancelInvestigationRelayJobs(ctx, dbgen.CancelInvestigationRelayJobsParams{
			OrgID: organization, InvestigationID: id,
		}); err != nil {
			return fmt.Errorf("cancelling Investigation-owned Relay work: %w", err)
		}
		current.Status = investigation.StatusCancelled
		result = current
		return recordMutationAudit(ctx, queries, principal, audit.ActionInvestigationCancelled,
			audit.Target{Kind: audit.TargetInvestigation, ID: id.String()}, nil)
	})
	if err != nil {
		return investigation.Investigation{}, err
	}
	return result, nil
}

func (p *Database) TriggerIncident(ctx context.Context, organization, id uuid.UUID) (investigation.Trigger, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return investigation.Trigger{}, err
	}
	row, err := p.queries.InvestigationTrigger(ctx, dbgen.InvestigationTriggerParams{OrgID: organization, IncidentID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return investigation.Trigger{}, investigation.ErrIncidentUnknown
	}
	if err != nil {
		return investigation.Trigger{}, fmt.Errorf("reading a trigger Incident: %w", err)
	}
	return investigationTriggerFromRow(row)
}

func (p *Database) InvestigationCandidates(
	ctx context.Context, organization uuid.UUID,
) ([]integrations.Integration, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return nil, err
	}
	rows, err := p.queries.InvestigationCandidates(ctx, organization)
	if err != nil {
		return nil, fmt.Errorf("listing investigation candidates: %w", err)
	}
	candidates := make([]integrations.Integration, 0, len(rows))
	for _, row := range rows {
		candidate, err := integrationFromRow(row.Integration, row.Installation)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, nil
}

func scanInvestigation(row pgx.Row) (investigation.Investigation, error) {
	var stored dbgen.Investigation
	var status investigation.Status
	var claimed bool
	var executionID uuid.NullUUID
	if err := row.Scan(&stored.InvestigationID, &stored.IncidentID, &stored.ConversationID,
		&stored.Subject, &stored.WindowFrom, &stored.WindowUntil, &status, &stored.Conclusion,
		&stored.StoppedBy, &stored.Error, &stored.SpendInputTokens, &stored.SpendOutputTokens,
		&stored.CreatedAt, &stored.ConcludedAt, &claimed, &executionID); err != nil {
		return investigation.Investigation{}, err
	}
	found, err := investigationFromRow(stored, status)
	found.Claimed = claimed
	found.ExecutionID = executionID.UUID
	return found, err
}

func investigationFromRow(row dbgen.Investigation, status investigation.Status) (investigation.Investigation, error) {
	if err := checkFiniteTimestamps(row.ConcludedAt); err != nil {
		return investigation.Investigation{}, fmt.Errorf("reading Investigation conclusion time: %w", err)
	}
	found := investigation.Investigation{
		ID: row.InvestigationID, IncidentID: uuid.UUID(row.IncidentID.Bytes),
		ConversationID: uuid.UUID(row.ConversationID.Bytes),
		Subject:        row.Subject, WindowFrom: row.WindowFrom, WindowUntil: row.WindowUntil,
		Status: status, StoppedBy: row.StoppedBy, Error: row.Error,
		Usage:     investigation.Usage{InputTokens: row.SpendInputTokens, OutputTokens: row.SpendOutputTokens},
		CreatedAt: row.CreatedAt, ConcludedAt: row.ConcludedAt.Time,
	}
	conclusion := row.Conclusion
	if len(conclusion) > 0 && string(conclusion) != "{}" {
		if err := json.Unmarshal(conclusion, &found.Conclusion); err != nil {
			return investigation.Investigation{}, fmt.Errorf("decoding conclusion: %w", err)
		}
		var err error
		found.Historical, err = investigation.ReadHistoricalCitations(conclusion, "impact", "findings", "hypotheses", "actions", "limitations")
		if err != nil {
			return investigation.Investigation{}, fmt.Errorf("reading historical Conclusion citations: %w", err)
		}
	}
	return found, nil
}

func investigationTriggerFromRow(row dbgen.InvestigationTriggerRow) (investigation.Trigger, error) {
	trigger := investigation.Trigger{
		IncidentID: row.IncidentID, IntegrationID: row.IntegrationID, Title: row.Title,
		Resolved: row.Status == int16(incident.StatusResolved), FirstSeenAt: row.FirstSeenAt,
		LastSeenAt: row.LastSeenAt, GeneratorURL: row.GeneratorUrl,
	}
	if err := json.Unmarshal(row.Labels, &trigger.Labels); err != nil {
		return investigation.Trigger{}, fmt.Errorf("decoding trigger labels: %w", err)
	}
	if err := json.Unmarshal(row.Annotations, &trigger.Annotations); err != nil {
		return investigation.Trigger{}, fmt.Errorf("decoding trigger annotations: %w", err)
	}
	return trigger, nil
}

func orEmptyStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

var ErrInvestigationCapacity = errors.New("organization has reached its waiting investigation limit")

func reserveWaitingInvestigations(
	ctx context.Context, queries *dbgen.Queries, organization uuid.UUID, maximum, requested int,
) error {
	if maximum <= 0 {
		return nil
	}
	if err := lockOrganizationAdmissions(ctx, queries, organization); err != nil {
		return err
	}
	return checkWaitingInvestigationCapacity(ctx, queries, organization, maximum, requested)
}

func checkWaitingInvestigationCapacity(ctx context.Context, queries *dbgen.Queries, org uuid.UUID, maximum, requested int) error {
	if maximum <= 0 {
		return nil
	}
	waiting, err := queries.CountWaitingInvestigations(ctx, org)
	if err != nil {
		return fmt.Errorf("counting organization waiting investigations: %w", err)
	}
	if int64(requested) > int64(maximum)-waiting {
		return ErrInvestigationCapacity
	}
	return nil
}

func lockInvestigation(ctx context.Context, queries *dbgen.Queries, org, id uuid.UUID) error {
	_, err := queries.LockInvestigation(ctx, dbgen.LockInvestigationParams{
		OrgID: org, InvestigationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return investigation.ErrUnknown
	}
	return err
}
