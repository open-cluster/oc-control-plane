package storage_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func claimFixtureInvestigation(ctx context.Context, db *storage.Database) (uuid.UUID, investigation.Investigation, bool, error) {
	org, claim, err := db.ClaimNextAgentExecution(ctx, time.Minute)
	if errors.Is(err, storage.ErrAgentExecutionUnavailable) {
		return uuid.Nil, investigation.Investigation{}, false, nil
	}
	if err != nil {
		return uuid.Nil, investigation.Investigation{}, false, err
	}
	opened, err := db.Investigation(ctx, org, claim.InvestigationID)
	return org, opened, err == nil, err
}

const (
	historicalInvestigationStarted   int16 = 1
	historicalInvestigationProgress  int16 = 2
	historicalInvestigationConcluded int16 = 6
)

func seedInvestigationEvent(ctx context.Context, db *storage.Database, org, id uuid.UUID, kind int16, details map[string]any) error {
	pool, err := poolForTest(db, org)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(details)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `INSERT INTO investigation_event (org_id, investigation_id, sequence, type, payload)
		SELECT $1, $2, coalesce(max(sequence), 0) + 1, $3, $4
		FROM investigation_event WHERE org_id = $1 AND investigation_id = $2`, org, id, kind, payload)
	return err
}

// seedInvestigationConclusion prepares retained records for Conversation and delivery reads.
func seedInvestigationConclusion(ctx context.Context, db *storage.Database, org, id uuid.UUID, conclusion investigation.Conclusion) error {
	pool, err := poolForTest(db, org)
	if err != nil {
		return err
	}
	report, err := json.Marshal(conclusion)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `WITH ended AS (
		UPDATE investigation SET status = 2, conclusion = $3, concluded_at = now()
		 WHERE org_id = $1 AND investigation_id = $2 RETURNING *
	), finished AS (
		UPDATE agent_execution SET status = 'completed', lease_expires_at = NULL, lease_token = NULL
		 WHERE org_id = $1 AND investigation_id = $2
	), reply AS (
		INSERT INTO conversation_message (org_id, conversation_id, sequence, role, text, investigation_id, window_from, window_until)
		SELECT i.org_id, i.conversation_id, (SELECT coalesce(max(m.sequence), 0) + 1 FROM conversation_message m
			WHERE m.org_id = i.org_id AND m.conversation_id = i.conversation_id), 2, $4, i.investigation_id, i.window_from, i.window_until
		FROM ended i WHERE i.conversation_id IS NOT NULL
	)
	INSERT INTO investigation_event (org_id, investigation_id, sequence, type, payload)
	SELECT i.org_id, i.investigation_id, (SELECT coalesce(max(sequence), 0) + 1 FROM investigation_event
		WHERE org_id = i.org_id AND investigation_id = i.investigation_id), $5,
		jsonb_build_object('summary', $4::text, 'status', $6::text) FROM ended i`,
		org, id, report, conclusion.Summary, historicalInvestigationConcluded, string(conclusion.Status))
	return err
}

func aTurn(
	t *testing.T, database *storage.Database, organization uuid.UUID,
) uuid.UUID {
	t.Helper()

	opened := openConversation(t, database, organization, "checkout is slow")
	say(t, database, organization, opened.ID, "what changed?")
	turn, took, err := openTurnForTest(database, context.Background(), organization, opened.ID,
		turnWindowLead)
	if err != nil || !took {
		t.Fatalf("opening a turn: took=%v err=%v", took, err)
	}
	return turn.InvestigationID
}

func appendEvents(
	t *testing.T, database *storage.Database, organization uuid.UUID,
	id uuid.UUID, types ...int16,
) {
	t.Helper()

	for position, eventType := range types {
		if err := seedInvestigationEvent(context.Background(), database, organization, id, eventType,
			map[string]any{"position": position}); err != nil {
			t.Fatalf("appending event %d: %v", position+1, err)
		}
	}
}

func TestInvestigationCannotBeDeletedThroughItsEventHistory(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	id := aTurn(t, database, organization)
	appendEvents(t, database, organization, id, historicalInvestigationStarted, historicalInvestigationConcluded)

	pool, err := poolForTest(database, organization)
	if err != nil {
		t.Fatalf("Pool: %v", err)
	}
	if _, err = pool.Exec(context.Background(), `
		DELETE FROM conversation_message WHERE investigation_id = $1`, id); err != nil {
		t.Fatalf("detaching the turn's messages: %v", err)
	}
	if _, err = pool.Exec(context.Background(), `
		DELETE FROM investigation WHERE investigation_id = $1`, id); err == nil {
		t.Fatal("deleting an Investigation erased its replay history")
	}

	var retained int
	err = pool.QueryRow(t.Context(), `SELECT count(*) FROM investigation_event
		WHERE org_id = $1 AND investigation_id = $2`, organization, id).Scan(&retained)
	if err != nil || retained != 2 {
		t.Fatalf("refused Investigation deletion retained %d events: %v", retained, err)
	}
}
