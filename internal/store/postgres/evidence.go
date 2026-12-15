package storage

import (
	"context"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

const toolRunOwnerJoins = `
	LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
	LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
	LEFT JOIN conversation source ON source.org_id = r.org_id
		AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)`

const citationUUID = `CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
	THEN (ref.value #>> '{}')::uuid END`

const citedInvestigations = `
	FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
	JOIN investigation i ON i.org_id = doc.org_id AND i.investigation_id = ` + citationUUID

const citedToolRunConversations = `
	SELECT source.conversation_id
	  FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
	  JOIN investigation_tool_run r ON r.org_id = doc.org_id AND r.tool_run_id = ` + citationUUID + toolRunOwnerJoins

const privateInvestigationSources = `
	SELECT 1 FROM conversation private
	 WHERE private.org_id = i.org_id AND private.source = 'slack'
	   AND (private.conversation_id = i.conversation_id OR private.conversation_id IN (
	        SELECT cited.conversation_id
	          FROM (SELECT i.org_id, i.conclusion AS body) doc
	          CROSS JOIN LATERAL (
	              SELECT i.conversation_id ` + citedInvestigations + `
	              UNION ALL ` + citedToolRunConversations + `
	          ) cited))`

const webInvestigationSource = "NOT EXISTS (" + privateInvestigationSources + ")"

func (p *Database) EvidenceMissing(ctx context.Context,
	organization, conversationID uuid.UUID,
	refs []investigation.EvidenceRef) (bool, error) {
	db, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return false, err
	}
	return evidenceMissing(ctx, db, organization, conversationID, refs, false)
}

func evidenceMissing(ctx context.Context, pool dbgen.DBTX, org, conversationID uuid.UUID,
	refs []investigation.EvidenceRef, allowFailed bool,
) (bool, error) {
	if len(refs) == 0 {
		return false, nil
	}
	ids := make([]uuid.UUID, 0, len(refs))
	for _, ref := range refs {
		ids = append(ids, ref.ToolRunID)
	}
	return dbgen.New(pool).MissingVisibleToolRunEvidence(ctx, dbgen.MissingVisibleToolRunEvidenceParams{
		OrgID: org, ToolRunIds: ids, Succeeded: int16(investigation.RunSucceeded),
		ConversationID: optionalUUID(conversationID), AllowFailed: allowFailed,
	})
}

func resolveHistoricalEvidence(ctx context.Context, pool *pgxpool.Pool, org, conversationID uuid.UUID,
	refs []investigation.HistoricalEvidenceRef,
) (map[investigation.HistoricalEvidenceRef]uuid.UUID, error) {
	runIDs := make([]uuid.UUID, 0, len(refs))
	investigationIDs := make([]uuid.UUID, 0, len(refs))
	ordinals := make([]int64, 0, len(refs))
	for _, ref := range refs {
		runIDs = append(runIDs, ref.ToolRunID)
		investigationIDs = append(investigationIDs, ref.InvestigationID)
		ordinals = append(ordinals, int64(ref.ToolRunOrdinal))
	}
	rows, err := dbgen.New(pool).ResolveHistoricalToolRunEvidence(ctx, dbgen.ResolveHistoricalToolRunEvidenceParams{
		OrgID:            org,
		ToolRunIds:       runIDs,
		InvestigationIds: investigationIDs,
		Ordinals:         ordinals,
		Succeeded:        int16(investigation.RunSucceeded),
		ConversationID:   optionalUUID(conversationID),
	})
	if err != nil {
		return nil, err
	}
	resolved := make(map[investigation.HistoricalEvidenceRef]uuid.UUID, len(refs))
	for _, row := range rows {
		resolved[refs[row.Position-1]] = row.ToolRunID
	}
	return resolved, nil
}

func validateAgentConclusionEvidence(ctx context.Context, tx querier, org uuid.UUID, execution AgentExecution,
	conclusion investigation.Conclusion,
) error {
	type citations struct {
		refs           []investigation.EvidenceRef
		requireSuccess bool
	}
	sections := []citations{{conclusion.Impact.EvidenceRefs, true}}
	for _, finding := range conclusion.Findings {
		if len(finding.EvidenceRefs) == 0 {
			return ErrAgentEvidenceUnavailable
		}
		sections = append(sections, citations{finding.EvidenceRefs, true})
	}
	for _, hypothesis := range conclusion.Hypotheses {
		sections = append(sections, citations{hypothesis.EvidenceRefs, true})
	}
	for _, action := range conclusion.Actions {
		sections = append(sections, citations{action.EvidenceRefs, true})
	}
	for _, limitation := range conclusion.Limitations {
		sections = append(sections, citations{limitation.EvidenceRefs, false})
	}
	var ids []uuid.UUID
	var requireSuccess []bool
	for _, section := range sections {
		seen := make(map[uuid.UUID]bool, len(section.refs))
		for _, ref := range section.refs {
			if ref.ToolRunID == uuid.Nil || seen[ref.ToolRunID] {
				return ErrAgentEvidenceUnavailable
			}
			seen[ref.ToolRunID] = true
			ids = append(ids, ref.ToolRunID)
			requireSuccess = append(requireSuccess, section.requireSuccess)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	var missing bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM unnest($3::uuid[], $4::boolean[]) ref(tool_run_id, require_success)
		WHERE NOT EXISTS (SELECT 1 FROM investigation_tool_run r
			WHERE r.org_id = $1 AND r.tool_run_id = ref.tool_run_id
			  AND r.execution_id = $2
			  AND r.outcome IS NOT NULL AND (NOT ref.require_success OR r.outcome = $5)))`,
		org, execution.ID, ids, requireSuccess, int16(investigation.RunSucceeded)).Scan(&missing)
	if err == nil && missing {
		return ErrAgentEvidenceUnavailable
	}
	return err
}

func resultEvidence(found investigation.Investigation) ([]investigation.EvidenceRef, []investigation.HistoricalEvidenceRef) {
	var refs []investigation.EvidenceRef
	var historical []investigation.HistoricalEvidenceRef
	add := func(section string, index int, evidence []investigation.EvidenceRef) {
		entries := found.Historical[section]
		if index < len(entries) {
			historical = append(historical, entries[index].EvidenceRefs...)
			for _, ordinal := range entries[index].RunRefs {
				historical = append(historical, investigation.HistoricalEvidenceRef{InvestigationID: found.ID, ToolRunOrdinal: ordinal})
			}
			return
		}
		refs = append(refs, evidence...)
	}
	add("impact", 0, found.Conclusion.Impact.EvidenceRefs)
	for index, finding := range found.Conclusion.Findings {
		add("findings", index, finding.EvidenceRefs)
	}
	for index, hypothesis := range found.Conclusion.Hypotheses {
		add("hypotheses", index, hypothesis.EvidenceRefs)
	}
	for index, action := range found.Conclusion.Actions {
		add("actions", index, action.EvidenceRefs)
	}
	return refs, historical
}

type historicalRun struct {
	investigation uuid.UUID
	ordinal       int
}

func resolveHistoricalPostmortemEvidence(result *postmortem.InvestigationResult,
	retained investigation.HistoricalCitations, runs map[historicalRun]uuid.UUID,
) {
	resolve := func(section string, index int, refs *[]investigation.EvidenceRef) {
		entries := retained[section]
		if index >= len(entries) {
			return
		}
		entry := entries[index]
		*refs = make([]investigation.EvidenceRef, 0, len(entry.EvidenceRefs)+len(entry.RunRefs))
		add := func(id uuid.UUID) {
			ref := investigation.EvidenceRef{ToolRunID: id}
			if !slices.Contains(*refs, ref) {
				*refs = append(*refs, ref)
			}
		}
		for _, ref := range entry.EvidenceRefs {
			id := ref.ToolRunID
			if ref.ToolRunOrdinal != 0 {
				resolved := runs[historicalRun{investigation: ref.InvestigationID, ordinal: ref.ToolRunOrdinal}]
				if id == uuid.Nil {
					id = resolved
				} else if id != resolved {
					id = uuid.Nil
				}
			}
			add(id)
		}
		for _, ordinal := range entry.RunRefs {
			id := runs[historicalRun{investigation: result.InvestigationID, ordinal: ordinal}]
			add(id)
		}
	}
	resolve("impact", 0, &result.Conclusion.Impact.EvidenceRefs)
	for i := range result.Conclusion.Findings {
		resolve("findings", i, &result.Conclusion.Findings[i].EvidenceRefs)
	}
	for i := range result.Conclusion.Hypotheses {
		resolve("hypotheses", i, &result.Conclusion.Hypotheses[i].EvidenceRefs)
	}
	for i := range result.Conclusion.Actions {
		resolve("actions", i, &result.Conclusion.Actions[i].EvidenceRefs)
	}
	for i := range result.Conclusion.Limitations {
		resolve("limitations", i, &result.Conclusion.Limitations[i].EvidenceRefs)
	}
}
