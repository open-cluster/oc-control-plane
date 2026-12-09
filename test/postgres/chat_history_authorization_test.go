package storage_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestInterruptedChatHistoryRechecksHistoricalAuthors(t *testing.T) {
	db, org, _ := twoOrganizationsInOneDatabase(t)
	pool, err := poolForTest(db, org)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	owner := executionOwner(t, db, org)
	demoted := executionOwner(t, db, org)
	disabled := executionOwner(t, db, org)
	chat := openConversation(t, db, org, "Historical Chat authorization")
	start := func(author authz.Principal, text string) storage.AgentExecution {
		t.Helper()
		queued, err := db.AdmitAgentChat(ctx, author, org, chat.ID, uuid.New(), conversation.NewMessage{Text: text})
		if err != nil {
			t.Fatal(err)
		}
		claimed, err := db.ClaimAgentExecution(ctx, org, queued.ID, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return claimed
	}
	fail := func(author authz.Principal, text string) {
		t.Helper()
		if err := db.FinishAgentExecution(ctx, org, start(author, text), execution.Failed, "", nil, investigation.Usage{}); err != nil {
			t.Fatal(err)
		}
	}
	fail(demoted, "demoted historical input")
	fail(owner, "authorized historical input")
	fail(disabled, "disabled historical input")
	if _, err := pool.Exec(ctx, `UPDATE organization_membership SET role = 'viewer'
		WHERE org_id = $1 AND user_id = $2`, org, demoted.UserID()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE app_user SET disabled_at = now() WHERE user_id = $1`, disabled.UserID()); err != nil {
		t.Fatal(err)
	}
	input, err := db.AgentChatInput(ctx, org, start(owner, "current input"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if input.Text != "current input" || len(input.Interrupted) != 1 ||
		input.Interrupted[0].Text != "authorized historical input" || input.Interrupted[0].Status != execution.Failed {
		t.Fatalf("recovered input = %+v", input)
	}
}
