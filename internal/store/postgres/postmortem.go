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

func (p *Database) GenerationInput(
	ctx context.Context, organization uuid.UUID, incidentID uuid.UUID,
) (postmortem.GenerationInput, error) {
	if err := requireOrganizationID(organization); err != nil {
		return postmortem.GenerationInput{}, err
	}
	var input postmortem.GenerationInput
	err := pgx.BeginTxFunc(ctx, p.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		var err error
		input, err = readPostmortemGenerationInput(ctx, p.queries.WithTx(tx), organization, incidentID)
		return err
	})
	if err != nil {
		return postmortem.GenerationInput{}, err
	}
	return input, nil
}

const maxPostmortemSnapshotRows = 256

func readPostmortemGenerationInput(
	ctx context.Context, queries *dbgen.Queries, organization, incidentID uuid.UUID,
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
	alerts, err := queries.ListPostmortemAlertEvents(ctx, dbgen.ListPostmortemAlertEventsParams{
		IncidentID: incidentID, OrgID: organization, RowLimit: maxPostmortemSnapshotRows + 1,
	})
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem alert events: %w", err)
	}
	if len(alerts) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	for _, alert := range alerts {
		input.AlertEvents = append(input.AlertEvents, postmortem.AlertEvent{
			Title: alert.Title, Summary: alert.Summary, At: alert.StartedAt,
		})
	}

	results, err := queries.ListPostmortemConclusions(ctx, dbgen.ListPostmortemConclusionsParams{
		IncidentID:      incidentID,
		OrgID:           organization,
		ConcludedStatus: int16(investigation.StatusConcluded),
		RowLimit:        maxPostmortemSnapshotRows + 1,
	})
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem conclusions: %w", err)
	}
	var retainedReports map[uuid.UUID]investigation.HistoricalCitations
	for index, row := range results {
		if index >= maxPostmortemSnapshotRows {
			return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
		}
		document := row.Conclusion
		if len(document) == 0 || string(document) == "{}" {
			continue
		}
		result := postmortem.InvestigationResult{InvestigationID: row.InvestigationID}
		if err := json.Unmarshal(document, &result.Conclusion); err != nil {
			return postmortem.GenerationInput{}, fmt.Errorf("decoding postmortem conclusion: %w", err)
		}
		retained, err := investigation.ReadHistoricalCitations(document, "impact", "findings", "hypotheses", "actions", "limitations")
		if err != nil {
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

	runs, err := queries.ListPostmortemRunEvidence(ctx, dbgen.ListPostmortemRunEvidenceParams{
		IncidentID: incidentID, OrgID: organization, RowLimit: maxPostmortemSnapshotRows + 1,
	})
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem tool runs: %w", err)
	}
	legacyRuns := make(map[historicalRun]uuid.UUID)
	for _, row := range runs {
		if err := checkFiniteTimestamps(row.FinishedAt); err != nil {
			return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Tool Run finish time: %w", err)
		}
		if !row.FinishedAt.Valid {
			return postmortem.GenerationInput{}, errors.New("completed Postmortem Tool Run has no finish time")
		}
		evidence := postmortem.RunEvidence{
			InvestigationID: uuid.UUID(row.InvestigationID.Bytes),
			Run: investigation.ToolRun{
				ID:         row.ToolRunID,
				Tool:       row.Tool,
				Purpose:    row.Purpose,
				Outcome:    investigation.RunOutcome(row.Outcome.Int16),
				Summary:    row.Summary,
				StartedAt:  row.StartedAt,
				FinishedAt: row.FinishedAt.Time,
			},
		}
		if row.Ordinal > 0 && len(retainedReports) > 0 {
			legacyRuns[historicalRun{investigation: evidence.InvestigationID, ordinal: int(row.Ordinal)}] = evidence.Run.ID
		}
		input.Runs = append(input.Runs, evidence)
	}
	if len(runs) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	for i := range input.Results {
		result := &input.Results[i]
		if retained := retainedReports[result.InvestigationID]; retained != nil {
			resolveHistoricalPostmortemEvidence(result, retained, legacyRuns)
		}
	}

	timeline, err := queries.ListPostmortemTimeline(ctx, dbgen.ListPostmortemTimelineParams{
		IncidentID: incidentID, OrgID: organization, RowLimit: maxPostmortemSnapshotRows + 1,
	})
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Investigation timeline: %w", err)
	}
	for _, point := range timeline {
		if err := checkFiniteTimestamps(point.OccurredAt); err != nil {
			return postmortem.GenerationInput{}, fmt.Errorf("reading Postmortem Investigation timeline: %w", err)
		}
		input.InvestigationTimeline = append(input.InvestigationTimeline, postmortem.TimelineEntry{
			InvestigationID: point.InvestigationID,
			At:              point.OccurredAt.Time,
			Description:     point.Description,
		})
	}

	if len(timeline) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	messages, err := queries.ListPostmortemMessages(ctx, dbgen.ListPostmortemMessagesParams{
		IncidentID:  incidentID,
		OrgID:       organization,
		MessageRole: int16(conversation.RoleUser),
		RowLimit:    maxPostmortemSnapshotRows + 1,
	})
	if err != nil {
		return postmortem.GenerationInput{}, fmt.Errorf("reading postmortem messages: %w", err)
	}
	if len(messages) > maxPostmortemSnapshotRows {
		return postmortem.GenerationInput{}, postmortem.ErrSnapshotTooLarge
	}
	for _, message := range messages {
		input.Messages = append(input.Messages, postmortem.Message{
			ConversationID: message.ConversationID,
			Author:         message.AuthorName,
			Text:           message.Text,
			At:             message.CreatedAt,
		})
	}
	return input, nil
}

func (p *Database) Postmortem(ctx context.Context, organization, incidentID uuid.UUID) (postmortem.Postmortem, error) {
	if err := requireOrganizationID(organization); err != nil {
		return postmortem.Postmortem{}, err
	}
	return readWebPostmortem(ctx, p.queries, organization, incidentID, false)
}

func readWebPostmortem(ctx context.Context, queries *dbgen.Queries, organization, incidentID uuid.UUID, lock bool) (postmortem.Postmortem, error) {
	if lock {
		return decodePostmortem(queries.LockWebPostmortem(ctx, dbgen.LockWebPostmortemParams{
			OrgID: organization, IncidentID: incidentID,
		}))
	}
	return decodePostmortem(queries.WebPostmortem(ctx, dbgen.WebPostmortemParams{
		OrgID: organization, IncidentID: incidentID,
	}))
}

func (p *Database) CreateDraft(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	if principal.Organization() != organization {
		return postmortem.Postmortem{}, ErrNotAMember
	}
	if err := requireOrganizationID(organization); err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
	queries := p.queries.WithTx(tx)
	if err := validatePostmortemDraft(ctx, queries, organization, draft, document); err != nil {
		return postmortem.Postmortem{}, err
	}
	if err := checkPostmortemTestimony(ctx, queries, organization, draft.IncidentID, sourceIDs); err != nil {
		return postmortem.Postmortem{}, err
	}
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
	if err := requireOrganizationID(organization); err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
	queries := p.queries.WithTx(tx)
	current, err := readWebPostmortem(ctx, queries, organization, draft.IncidentID, true)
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
	if err := validatePostmortemDraft(ctx, queries, organization, draft, document); err != nil {
		return postmortem.Postmortem{}, err
	}
	if err := checkPostmortemTestimony(ctx, queries, organization, draft.IncidentID, sourceIDs); err != nil {
		return postmortem.Postmortem{}, err
	}
	written, err := decodePostmortem(queries.ReplaceWebPostmortemDraft(ctx, dbgen.ReplaceWebPostmortemDraftParams{
		IncidentID: draft.IncidentID,
		OrgID:      organization,
		Status:     string(postmortem.StatusDraft),
		Revision:   int64(draft.Revision),
		Document:   document,
	}))
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return written, recordMutationAudit(ctx, queries, principal, audit.ActionPostmortemRegenerated,
		audit.Target{Kind: audit.TargetPostmortem, ID: written.IncidentID.String()}, audit.Detail{"revision": written.Revision})
}

// Keep source Conversations locked until the new draft commits. Otherwise a
// deletion during model generation could publish testimony from a removed source.
func checkPostmortemTestimony(ctx context.Context, queries *dbgen.Queries, organization, incidentID uuid.UUID, sourceIDs []uuid.UUID) error {
	if len(sourceIDs) == 0 {
		return nil
	}
	locked, err := queries.LockPostmortemTestimony(ctx, dbgen.LockPostmortemTestimonyParams{
		OrgID: organization, IncidentID: incidentID, ConversationIds: sourceIDs,
	})
	if err != nil {
		return err
	}
	if len(locked) != len(sourceIDs) {
		return postmortem.ErrSourceChanged
	}
	return nil
}

func validatePostmortemDraft(
	ctx context.Context, queries *dbgen.Queries, organization uuid.UUID, draft postmortem.Postmortem, document []byte,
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
	missing, err := hasMissingVisibleToolRunEvidence(ctx, queries, organization, uuid.Nil, cited, false)
	if err != nil {
		return err
	}
	if missing {
		return postmortem.ErrDraftGeneration
	}
	missing, err = hasMissingVisibleToolRunEvidence(ctx, queries, organization, uuid.Nil, timeline, true)
	if err != nil {
		return err
	}
	if missing {
		return postmortem.ErrDraftGeneration
	}
	private, err := queries.PostmortemDocumentUsesPrivateSources(ctx, dbgen.PostmortemDocumentUsesPrivateSourcesParams{
		OrgID: organization, Document: document,
	})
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
	if err := requireOrganizationID(organization); err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		current, err := readWebPostmortem(ctx, queries, organization, incidentID, true)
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
		missing, err := hasMissingVisibleToolRunEvidence(ctx, queries, organization, uuid.Nil, refs, false)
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
			missing, err := hasMissingVisibleToolRunEvidence(ctx, queries, organization, uuid.Nil, timelineRefs, true)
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
		saved, err := decodePostmortem(queries.CorrectWebPostmortem(ctx, dbgen.CorrectWebPostmortemParams{
			IncidentID: incidentID,
			OrgID:      organization,
			Revision:   int64(current.Revision),
			Document:   document,
		}))
		if errors.Is(err, postmortem.ErrUnknown) {
			return postmortem.ErrUnavailableEvidence
		}
		if err != nil {
			return err
		}
		result = saved
		return recordMutationAudit(ctx, queries, principal, audit.ActionPostmortemCorrected,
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
	if err := requireOrganizationID(organization); err != nil {
		return postmortem.Postmortem{}, err
	}
	var result postmortem.Postmortem
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		reviewed, err := decodePostmortem(queries.ReviewWebPostmortem(ctx, dbgen.ReviewWebPostmortemParams{
			IncidentID:     incidentID,
			OrgID:          organization,
			ReviewedStatus: string(postmortem.StatusReviewed),
			UserID:         principal.UserID(),
			DraftStatus:    string(postmortem.StatusDraft),
		}))
		if errors.Is(err, postmortem.ErrUnknown) {
			current, readErr := readWebPostmortem(ctx, queries, organization, incidentID, false)
			if readErr == nil && current.Status == postmortem.StatusReviewed {
				return postmortem.ErrAlreadyReviewed
			}
		}
		if err != nil {
			return err
		}
		result = reviewed
		return recordMutationAudit(ctx, queries, principal, audit.ActionPostmortemReviewed,
			audit.Target{Kind: audit.TargetPostmortem, ID: reviewed.IncidentID.String()}, audit.Detail{"revision": reviewed.Revision})
	})
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return result, nil
}

func decodePostmortem(row dbgen.Postmortem, err error) (postmortem.Postmortem, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return postmortem.Postmortem{}, postmortem.ErrUnknown
	}
	if err != nil {
		return postmortem.Postmortem{}, err
	}
	return postmortemFromRow(row)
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
