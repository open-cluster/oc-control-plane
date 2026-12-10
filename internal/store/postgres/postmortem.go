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
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

var _ postmortem.Store = (*Database)(nil)

const postmortemColumns = `incident_id, status, revision, document, created_at,
	updated_at, reviewed_at, reviewed_by_user_id`

const privatePostmortemReferences = `WHERE EXISTS (
	    SELECT 1 FROM (` + citedToolRunConversations + `) cited
	    JOIN conversation private ON private.org_id = doc.org_id AND private.conversation_id = cited.conversation_id
	    WHERE private.source = 'slack'
	) OR EXISTS (
	    SELECT 1 ` + citedInvestigations + ` WHERE NOT (` + webInvestigationSource + `)
	)`

const webPostmortemSource = `NOT p.source_restricted AND NOT EXISTS (
	SELECT 1 FROM (SELECT p.org_id, p.document AS body) doc ` + privatePostmortemReferences + `)`

func (p *Database) GenerationInput(
	ctx context.Context, organization uuid.UUID, incidentID uuid.UUID,
) (postmortem.GenerationInput, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return postmortem.GenerationInput{}, err
	}
	var input postmortem.GenerationInput
	err = pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		var err error
		input, err = readPostmortemGenerationInput(ctx, tx, p.queries.WithTx(tx), organization, incidentID)
		return err
	})
	if err != nil {
		return postmortem.GenerationInput{}, err
	}
	return input, nil
}

const maxPostmortemSnapshotRows = 256

func readPostmortemGenerationInput(
	ctx context.Context, tx pgx.Tx, queries *dbgen.Queries, organization, incidentID uuid.UUID,
) (postmortem.GenerationInput, error) {
	record, err := queries.PostmortemIncident(ctx, dbgen.PostmortemIncidentParams{
		OrgID: organization, IncidentID: incidentID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return postmortem.GenerationInput{}, postmortem.ErrUnknown
	}
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Incident: %w", err)
	}
	if err := checkFiniteTimestamps(record.ResolvedAt); err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Incident: %w", err)
	}
	if incident.Status(record.Status) != incident.StatusResolved || !record.ResolvedAt.Valid {
		return postmortem.GenerationInput{}, postmortem.ErrNotEligible
	}
	input := postmortem.GenerationInput{
		IncidentID: incidentID, Title: record.Title,
		FirstSeenAt: record.FirstSeenAt, ResolvedAt: record.ResolvedAt.Time,
	}
	alerts, err := tx.Query(ctx, `
		SELECT title, summary, started_at
		  FROM alert_event
		 WHERE incident_id = $1 AND org_id = $2
		 ORDER BY started_at, alert_event_id LIMIT $3`, incidentID, organization, maxPostmortemSnapshotRows+1)
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem alert events: %w", err)
	}
	for alerts.Next() {
		var alert postmortem.AlertEvent
		if err = alerts.Scan(&alert.Title, &alert.Summary, &alert.At); err != nil {
			alerts.Close()
			return postmortem.GenerationInput{}, fmt.Errorf("scanning postmortem alert event: %w", err)
		}
		input.AlertEvents = append(input.AlertEvents, alert)
	}
	err = alerts.Err()
	alerts.Close()
	if len(input.AlertEvents) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem alert events: %w", err)
	}

	results, err := tx.Query(ctx, `
		SELECT i.investigation_id, i.conclusion
		  FROM investigation i`+investigationExecutionJoin+`
		 WHERE i.incident_id = $1 AND i.org_id = $2 AND `+investigationLifecycleStatus+` = $3
		   AND `+webInvestigationSource+`
		 ORDER BY i.created_at, i.investigation_id LIMIT $4`, incidentID, organization,
		int16(investigation.StatusConcluded), maxPostmortemSnapshotRows+1)
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem conclusions: %w", err)
	}
	var retainedReports map[uuid.UUID]investigation.HistoricalCitations
	var conclusions int
	for results.Next() {
		conclusions++
		if conclusions > maxPostmortemSnapshotRows {
			results.Close()
			return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
		}
		var result postmortem.InvestigationResult
		var document []byte
		if err = results.Scan(&result.InvestigationID, &document); err != nil {
			results.Close()
			return postmortem.GenerationInput{}, fmt.Errorf("scanning postmortem conclusion: %w", err)
		}
		if len(document) > 0 && string(document) != "{}" {
			if err = json.Unmarshal(document, &result.Conclusion); err != nil {
				results.Close()
				return postmortem.GenerationInput{}, fmt.Errorf("decoding postmortem conclusion: %w", err)
			}
			retained, err := investigation.ReadHistoricalCitations(document, "impact", "findings", "hypotheses", "actions", "limitations")
			if err != nil {
				results.Close()
				return postmortem.GenerationInput{}, fmt.Errorf("reading historical Postmortem citations: %w", err)
			}
			if len(retained) > 0 {
				if retainedReports == nil {
					retainedReports = make(map[uuid.UUID]investigation.HistoricalCitations)
				}
				retainedReports[result.InvestigationID] = retained
			}
			input.Results = append(input.Results, result)
		}
	}
	err = results.Err()
	results.Close()
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem conclusions: %w", err)
	}

	runs, err := tx.Query(ctx, `
		SELECT i.investigation_id, r.tool_run_id, coalesce(r.ordinal, 0), r.tool, r.purpose,
		       r.outcome, r.summary, r.started_at, r.finished_at
		  FROM investigation_tool_run r `+toolRunOwnerJoins+`
		 WHERE i.incident_id = $1 AND r.org_id = $2 AND r.outcome IS NOT NULL AND `+webInvestigationSource+`
		 ORDER BY i.created_at, r.ordinal, r.started_at, r.tool_run_id LIMIT $3`,
		incidentID, organization, maxPostmortemSnapshotRows+1)
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem tool runs: %w", err)
	}
	legacyRuns := make(map[historicalRun]uuid.UUID)
	for runs.Next() {
		var evidence postmortem.RunEvidence
		var ordinal int
		if err = runs.Scan(&evidence.InvestigationID, &evidence.Run.ID, &ordinal,
			&evidence.Run.Tool, &evidence.Run.Purpose,
			&evidence.Run.Outcome, &evidence.Run.Summary, &evidence.Run.StartedAt,
			&evidence.Run.FinishedAt); err != nil {
			runs.Close()
			return postmortem.GenerationInput{}, fmt.Errorf("scanning postmortem tool run: %w", err)
		}
		if ordinal > 0 && len(retainedReports) > 0 {
			legacyRuns[historicalRun{investigation: evidence.InvestigationID, ordinal: ordinal}] = evidence.Run.ID
		}
		input.Runs = append(input.Runs, evidence)
	}
	err = runs.Err()
	runs.Close()
	if len(input.Runs) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem tool runs: %w", err)
	}
	for i := range input.Results {
		result := &input.Results[i]
		if retained := retainedReports[result.InvestigationID]; retained != nil {
			resolveHistoricalPostmortemEvidence(result, retained, legacyRuns)
		}
	}

	timeline, err := tx.Query(ctx, `
		SELECT i.investigation_id::text, point.at, point.description
		  FROM investigation i
		  LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
		  CROSS JOIN LATERAL (VALUES
		      (e.started_at, 'Investigation started'),
		      (i.concluded_at,
		       CASE `+investigationLifecycleStatus+` WHEN 2 THEN 'Investigation concluded'
		                     WHEN 3 THEN 'Investigation failed'
		                     WHEN 4 THEN 'Investigation cancelled' END)
		  ) point(at, description)
		 WHERE i.incident_id = $1 AND i.org_id = $2 AND point.at IS NOT NULL AND point.description IS NOT NULL
		   AND `+webInvestigationSource+` ORDER BY point.at, i.investigation_id LIMIT $3`,
		incidentID, organization, maxPostmortemSnapshotRows+1)
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Investigation timeline: %w", err)
	}
	for timeline.Next() {
		var entry postmortem.TimelineEntry
		if err := timeline.Scan(&entry.InvestigationID, &entry.At, &entry.Description); err != nil {
			timeline.Close()
			return postmortem.GenerationInput{}, fmt.Errorf("scanning Postmortem Investigation timeline: %w", err)
		}
		input.InvestigationTimeline = append(input.InvestigationTimeline, entry)
	}
	err = timeline.Err()
	timeline.Close()
	if len(input.InvestigationTimeline) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Investigation timeline: %w", err)
	}

	messages, err := tx.Query(ctx, `
		SELECT m.conversation_id, m.author_name, m.text, m.created_at
		  FROM conversation_message m
		  JOIN conversation c
		    ON c.org_id = m.org_id AND c.conversation_id = m.conversation_id
		  LEFT JOIN investigation i
		    ON i.org_id = m.org_id AND i.investigation_id = m.investigation_id
		 WHERE c.incident_id = $1 AND m.org_id = $2 AND c.source = 'web' AND c.deleted_at IS NULL
		   AND m.role = $3 AND btrim(m.author_id) <> '' AND btrim(m.author_name) <> '' AND `+webInvestigationSource+`
		 ORDER BY m.created_at, m.conversation_id, m.sequence LIMIT $4`,
		incidentID, organization, int16(conversation.RoleUser), maxPostmortemSnapshotRows+1)
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem messages: %w", err)
	}
	for messages.Next() {
		var message postmortem.Message
		if err = messages.Scan(&message.ConversationID, &message.Author, &message.Text, &message.At); err != nil {
			messages.Close()
			return postmortem.GenerationInput{}, fmt.Errorf("scanning postmortem message: %w", err)
		}
		input.Messages = append(input.Messages, message)
	}
	err = messages.Err()
	messages.Close()
	if len(input.Messages) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem messages: %w", err)
	}
	return input, nil
}

func (p *Database) Postmortem(
	ctx context.Context, organization uuid.UUID, incidentID uuid.UUID,
) (postmortem.Postmortem, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return readWebPostmortem(ctx, pool, organization, incidentID, false)
}

func readWebPostmortem(ctx context.Context, queries querier, organization, incidentID uuid.UUID, lock bool) (postmortem.Postmortem, error) {
	query := `SELECT ` + postmortemColumns + `
		FROM postmortem p WHERE incident_id = $1 AND org_id = $2 AND ` + webPostmortemSource
	if lock {
		query += " FOR UPDATE"
	}
	return scanPostmortem(queries.QueryRow(ctx, query, incidentID, organization))
}

func (p *Database) CreateDraft(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	if principal.Organization() != organization {
		return postmortem.Postmortem{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		result, err = p.createPostmortemDraft(ctx, tx, principal, organization, draft, sourceIDs)
		return err
	})
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return result, nil
}
func (p *Database) createPostmortemDraft(
	ctx context.Context, tx pgx.Tx, principal authz.Principal, organization uuid.UUID,
	draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	document, err := postmortem.MarshalStored(draft)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	if err := validatePostmortemDraft(ctx, tx, organization, draft, document); err != nil {
		return postmortem.Postmortem{}, err
	}
	if err := checkPostmortemTestimony(ctx, tx, organization, draft.IncidentID, sourceIDs); err != nil {
		return postmortem.Postmortem{}, err
	}
	queries := p.queries.WithTx(tx)
	row, err := queries.CreatePostmortemDraft(ctx, dbgen.CreatePostmortemDraftParams{
		OrgID: organization, IncidentID: draft.IncidentID, Status: string(postmortem.StatusDraft), Document: document,
	})
	if isUniqueViolation(err, "postmortem_pkey") {
		return postmortem.Postmortem{}, postmortem.ErrAlreadyExists
	}
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	created, err := postmortemFromRow(row)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return created, recordMutationAudit(ctx, queries, principal, audit.ActionPostmortemCreated,
		audit.Target{Kind: audit.TargetPostmortem, ID: created.IncidentID.String()}, audit.Detail{"revision": created.Revision})
}

func (p *Database) ReplaceDraft(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	currentStatus postmortem.Status, draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	if principal.Organization() != organization {
		return postmortem.Postmortem{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		result, err = p.replacePostmortemDraft(ctx, tx, principal, organization, currentStatus, draft, sourceIDs)
		return err
	})
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return result, nil
}
func (p *Database) replacePostmortemDraft(
	ctx context.Context, tx pgx.Tx, principal authz.Principal, organization uuid.UUID,
	currentStatus postmortem.Status, draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	current, err := readWebPostmortem(ctx, tx, organization, draft.IncidentID, true)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	if current.Revision+1 != draft.Revision || current.Status != currentStatus {
		return postmortem.Postmortem{}, postmortem.ErrRevisionChanged
	}
	draft.ReviewedAt = time.Time{}
	draft.ReviewedByUserID = nil
	document, err := postmortem.MarshalStored(draft)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	if err := validatePostmortemDraft(ctx, tx, organization, draft, document); err != nil {
		return postmortem.Postmortem{}, err
	}
	if err := checkPostmortemTestimony(ctx, tx, organization, draft.IncidentID, sourceIDs); err != nil {
		return postmortem.Postmortem{}, err
	}
	written, err := scanPostmortem(tx.QueryRow(ctx, `
			UPDATE postmortem p
			   SET status = $3, revision = $4, document = $5, updated_at = now(),
			       reviewed_at = NULL, reviewed_by_user_id = NULL
			 WHERE incident_id = $1 AND org_id = $2 AND `+webPostmortemSource+`
			RETURNING `+postmortemColumns,
		draft.IncidentID, organization, postmortem.StatusDraft,
		draft.Revision, document))
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return written, recordMutationAudit(ctx, p.queries.WithTx(tx), principal, audit.ActionPostmortemRegenerated,
		audit.Target{Kind: audit.TargetPostmortem, ID: written.IncidentID.String()}, audit.Detail{"revision": written.Revision})
}

// Keep source Conversations locked until the new draft commits. Otherwise a
// deletion during model generation could publish testimony from a removed source.
func checkPostmortemTestimony(
	ctx context.Context,
	tx pgx.Tx,
	organization uuid.UUID,
	incidentID uuid.UUID,
	sourceIDs []uuid.UUID,
) error {
	if len(sourceIDs) == 0 {
		return nil
	}
	rows, err := tx.Query(ctx, `
		SELECT conversation_id
		FROM conversation
		WHERE org_id = $1 AND incident_id = $2
		  AND source = 'web' AND deleted_at IS NULL
		  AND conversation_id = ANY($3::uuid[])
		FOR SHARE`, organization, incidentID, sourceIDs)
	if err != nil {
		return err
	}
	var found int
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		found++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if found != len(sourceIDs) {
		return postmortem.ErrSourceChanged
	}
	return nil
}

func validatePostmortemDraft(
	ctx context.Context, tx pgx.Tx, organization uuid.UUID, draft postmortem.Postmortem, document []byte,
) error {
	var cited, timeline []investigation.EvidenceRef
	for _, statements := range [][]postmortem.CitedStatement{draft.RootCauses, draft.ContributingFactors} {
		for _, statement := range statements {
			cited = append(cited, statement.EvidenceRefs...)
		}
	}
	for _, action := range draft.ActionItems {
		cited = append(cited, action.EvidenceRefs...)
	}
	for _, entry := range draft.Timeline {
		timeline = append(timeline, entry.EvidenceRefs...)
	}
	missing, err := evidenceMissing(ctx, tx, organization, uuid.Nil, cited, false)
	if err != nil {
		return err
	}
	if missing {
		return postmortem.ErrDraftGeneration
	}
	missing, err = evidenceMissing(ctx, tx, organization, uuid.Nil, timeline, true)
	if err != nil {
		return err
	}
	if missing {
		return postmortem.ErrDraftGeneration
	}
	var private bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM (SELECT $1::uuid AS org_id, $2::jsonb AS body) doc `+privatePostmortemReferences+`)`,
		organization, document).Scan(&private)
	if err != nil {
		return err
	}
	if private {
		return postmortem.ErrDraftGeneration
	}
	return nil
}

func (p *Database) Correct(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	incidentID uuid.UUID, corrections postmortem.Corrections,
) (postmortem.Postmortem, error) {
	if principal.Organization() != organization {
		return postmortem.Postmortem{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		current, err := readWebPostmortem(ctx, tx, organization, incidentID, true)
		if err != nil {
			return err
		}
		if current.Status == postmortem.StatusReviewed {
			return postmortem.ErrAlreadyReviewed
		}
		var refs []investigation.EvidenceRef
		for _, statements := range []*[]postmortem.CitedStatement{corrections.RootCauses, corrections.ContributingFactors} {
			if statements == nil {
				continue
			}
			for _, statement := range *statements {
				refs = append(refs, statement.EvidenceRefs...)
			}
		}
		if corrections.ActionItems != nil {
			for _, action := range *corrections.ActionItems {
				refs = append(refs, action.EvidenceRefs...)
			}
		}
		missing, err := evidenceMissing(ctx, tx, organization, uuid.Nil, refs, false)
		if err != nil {
			return err
		}
		if missing {
			return postmortem.ErrUnavailableEvidence
		}
		if corrections.Timeline != nil {
			var timelineRefs []investigation.EvidenceRef
			for _, entry := range *corrections.Timeline {
				timelineRefs = append(timelineRefs, entry.EvidenceRefs...)
			}
			missing, err := evidenceMissing(ctx, tx, organization, uuid.Nil, timelineRefs, true)
			if err != nil {
				return err
			}
			if missing {
				return postmortem.ErrUnavailableEvidence
			}
		}
		current = postmortem.ApplyCorrections(current, corrections)
		current.Revision++
		document, err := postmortem.MarshalStored(current)
		if err != nil {
			return err
		}
		saved, err := scanPostmortem(tx.QueryRow(ctx, `
				UPDATE postmortem SET revision = $3, document = $4, updated_at = now()
				 WHERE incident_id = $1 AND org_id = $2 AND NOT EXISTS (
				     SELECT 1 FROM (SELECT $2::uuid AS org_id, $4::jsonb AS body) doc `+privatePostmortemReferences+`)
				 RETURNING `+postmortemColumns,
			incidentID, organization, current.Revision, document))
		if errors.Is(err, postmortem.ErrUnknown) {
			return postmortem.ErrUnavailableEvidence
		}
		if err != nil {
			return err
		}
		result = saved
		return recordMutationAudit(ctx, p.queries.WithTx(tx), principal, audit.ActionPostmortemCorrected,
			audit.Target{Kind: audit.TargetPostmortem, ID: saved.IncidentID.String()}, audit.Detail{"revision": saved.Revision})
	})
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return result, nil
}

func (p *Database) Review(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	incidentID uuid.UUID,
) (postmortem.Postmortem, error) {
	if principal.Organization() != organization {
		return postmortem.Postmortem{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		reviewed, err := scanPostmortem(tx.QueryRow(ctx, `
				UPDATE postmortem p
				   SET status = $3, reviewed_at = now(), reviewed_by_user_id = $4, updated_at = now()
				 WHERE incident_id = $1 AND org_id = $2 AND status = $5 AND `+webPostmortemSource+`
				RETURNING `+postmortemColumns,
			incidentID, organization, postmortem.StatusReviewed,
			principal.UserID(), postmortem.StatusDraft))
		if errors.Is(err, postmortem.ErrUnknown) {
			current, readErr := readWebPostmortem(ctx, tx, organization, incidentID, false)
			if readErr == nil && current.Status == postmortem.StatusReviewed {
				return postmortem.ErrAlreadyReviewed
			}
		}
		if err != nil {
			return err
		}
		result = reviewed
		return recordMutationAudit(ctx, p.queries.WithTx(tx), principal, audit.ActionPostmortemReviewed,
			audit.Target{Kind: audit.TargetPostmortem, ID: reviewed.IncidentID.String()}, audit.Detail{"revision": reviewed.Revision})
	})
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return result, nil
}

func scanPostmortem(row pgx.Row) (postmortem.Postmortem, error) {
	var stored dbgen.Postmortem
	if err := row.Scan(&stored.IncidentID, &stored.Status, &stored.Revision, &stored.Document,
		&stored.CreatedAt, &stored.UpdatedAt, &stored.ReviewedAt, &stored.ReviewedByUserID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return postmortem.Postmortem{}, postmortem.ErrUnknown
		}
		return postmortem.Postmortem{}, err
	}
	return postmortemFromRow(stored)
}

func postmortemFromRow(row dbgen.Postmortem) (postmortem.Postmortem, error) {
	if err := checkFiniteTimestamps(row.ReviewedAt); err != nil {
		return postmortem.Postmortem{}, fmt.Errorf("reading Postmortem review time: %w", err)
	}
	var found postmortem.Postmortem
	if err := json.Unmarshal(row.Document, &found); err != nil {
		return postmortem.Postmortem{}, fmt.Errorf("decoding Postmortem: %w", err)
	}
	found.IncidentID = row.IncidentID
	found.Status = postmortem.Status(row.Status)
	found.Revision = int(row.Revision)
	found.CreatedAt = row.CreatedAt
	found.UpdatedAt = row.UpdatedAt
	found.ReviewedByUserID = nil
	if row.ReviewedByUserID.Valid {
		userID := uuid.UUID(row.ReviewedByUserID.Bytes)
		found.ReviewedByUserID = &userID
	}
	if row.ReviewedAt.Valid {
		found.ReviewedAt = row.ReviewedAt.Time
	}
	return found, nil
}
