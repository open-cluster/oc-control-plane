package storage_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func completeSlackChat(t *testing.T, database *storage.Database, org uuid.UUID) (storage.AgentExecution, uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	integration, err := connectSlack(t, database, org, "Slack", slackInstallation("TNATIVE"))
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := database.RecordSlackMessage(ctx, org, storage.SlackMessage{
		Integration: integration.ID, ContentDigest: randomDigest(t), Channel: "CNATIVE", Thread: "1.0",
		MessageID: "1.0", Subject: "Native Chat", AuthorID: "UOWNER", Text: "What changed?",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, claimed, err := database.ClaimNextAgentExecution(ctx, time.Minute)
	if err != nil || claimed.ConversationID != accepted.Conversation || claimed.InvestigationID != uuid.Nil {
		t.Fatalf("native Chat claim = %+v: %v", claimed, err)
	}
	if err := database.FinishAgentExecution(ctx, org, claimed, execution.Completed, "Committed reply", nil,
		investigation.Usage{}); err != nil {
		t.Fatal(err)
	}
	return claimed, integration.ID
}

func claimSlackReply(t *testing.T, database *storage.Database) slack.Reply {
	t.Helper()
	replies, err := database.ClaimSlackReplies(t.Context(), 10, time.Minute)
	if err != nil || len(replies) != 1 {
		t.Fatalf("Slack replies = %+v: %v", replies, err)
	}
	return replies[0]
}

func TestSlackQuestionRemainsPendingAfterDeliveryFailureAndElapsedTime(t *testing.T) {
	database, org := migratedDatabase(t)
	ctx := t.Context()
	integration, err := connectSlack(t, database, org, "Slack", slackInstallation("TEXPIRY"))
	if err != nil {
		t.Fatal(err)
	}
	message := storage.SlackMessage{Integration: integration.ID, ContentDigest: randomDigest(t), Channel: "CEXPIRY",
		Thread: "1.0", MessageID: "1.0", Subject: "First question", AuthorID: "UOWNER", Text: "What changed?"}
	if _, err := database.RecordSlackMessage(ctx, org, message); err != nil {
		t.Fatal(err)
	}
	reply := claimSlackReply(t, database)
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE agent_execution SET status = 'needs_input',
		pending_input = jsonb_build_object('occurrenceId', gen_random_uuid(), 'waitingSince', clock_timestamp())
		WHERE org_id = $1 AND execution_id = $2`, org, reply.ID); err != nil {
		t.Fatal(err)
	}
	if err := database.RetrySlackReply(ctx, org, reply.ID, reply.ClaimToken, time.Now(), "delivery expired", true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ClaimNextAgentExecution(ctx, time.Minute); !errors.Is(err, storage.ErrAgentExecutionUnavailable) {
		t.Fatalf("a failed delivery should leave the active question pending: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE agent_execution SET created_at = clock_timestamp() - interval '25 hours', pending_input = pending_input ||
		jsonb_build_object('waitingSince', clock_timestamp() - interval '25 hours')
		WHERE org_id = $1 AND execution_id = $2`, org, reply.ID); err != nil {
		t.Fatal(err)
	}
	_, _, _ = database.ClaimNextAgentExecution(ctx, time.Minute)
	var status string
	var delivery int
	if err := pool.QueryRow(ctx, `SELECT e.status, r.status FROM agent_execution e JOIN slack_reply r USING (org_id, execution_id)
		WHERE e.org_id = $1 AND e.execution_id = $2`, org, reply.ID).Scan(&status, &delivery); err != nil {
		t.Fatal(err)
	}
	if status != "needs_input" || delivery != storage.SlackReplyFailed {
		t.Fatalf("the question must remain pending after a delivery failure, got execution=%s delivery=%d", status, delivery)
	}
	message.ContentDigest, message.MessageID, message.Text = randomDigest(t), "2.0", "A follow-up"
	if _, err := database.RecordSlackMessage(ctx, org, message); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ClaimNextAgentExecution(ctx, time.Minute); !errors.Is(err, storage.ErrAgentExecutionUnavailable) {
		t.Fatalf("unanswered input must keep later Messages queued: %v", err)
	}
}

func TestSlackChatExecutionOwesOneDeliveryWithoutAnInvestigation(t *testing.T) {
	database, org, other := twoOrganizationsInOneDatabase(t)
	ctx := t.Context()
	chat, integration := completeSlackChat(t, database, org)
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	var owed int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM slack_reply
		WHERE org_id = $1 AND execution_id = $2`, org, chat.ID).Scan(&owed); err != nil || owed != 1 {
		t.Fatalf("accepted Chat owns %d delivery records before polling: %v", owed, err)
	}
	reply := claimSlackReply(t, database)
	if reply.ID != chat.ID || reply.Integration != integration ||
		reply.Channel != "CNATIVE" || reply.Thread != "1.0" {
		t.Fatalf("Chat delivery = %+v", reply)
	}
	snapshot, err := database.SlackReplySnapshot(ctx, org, reply)
	if err != nil || snapshot.Status != "completed" || snapshot.Message == nil || snapshot.Message.Text != "Committed reply" {
		t.Fatalf("Slack snapshot = %+v: %v", snapshot, err)
	}
	crossOrg := reply
	crossOrg.Organization = other
	otherThread := reply
	otherThread.Thread = "9.9"
	for _, invalid := range []slack.Reply{crossOrg, otherThread} {
		if _, err := database.SlackReplySnapshot(ctx, invalid.Organization, invalid); !errors.Is(err, slack.ErrReplyClaimLost) {
			t.Fatalf("incorrect source could read Slack content: %v", err)
		}
	}
	if more, err := database.ClaimSlackReplies(ctx, 10, time.Minute); err != nil || len(more) != 0 {
		t.Fatalf("concurrent Slack claims = %+v: %v", more, err)
	}
}

func TestSlackRetryKeepsMessageAndRejectsSupersededClaims(t *testing.T) {
	database, org := migratedDatabase(t)
	ctx := t.Context()
	chat, integration := completeSlackChat(t, database, org)
	first := claimSlackReply(t, database)
	if err := database.BeginSlackReplyPost(ctx, org, chat.ID, first.ClaimToken); err != nil {
		t.Fatal(err)
	}
	const messageTS = "2.0"
	digest := []byte{9, 7, 6}
	if err := database.AdvanceSlackReply(ctx, org, chat.ID, first.ClaimToken, messageTS, digest); err != nil {
		t.Fatal(err)
	}
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE slack_reply SET leased_until = now() - interval '1 second'
		WHERE org_id = $1 AND reply_id = $2`, org, chat.ID); err != nil {
		t.Fatal(err)
	}
	if err := database.AdvanceSlackReply(ctx, org, chat.ID, first.ClaimToken, messageTS, digest); !errors.Is(err, slack.ErrReplyClaimLost) {
		t.Fatalf("expired claim could write before reassignment: %v", err)
	}
	current := claimSlackReply(t, database)
	if current.Channel != first.Channel || current.Thread != first.Thread || current.MessageTS != messageTS ||
		string(current.DeliveredDigest) != string(digest) || current.PostingStarted {
		t.Fatalf("reclaimed delivery lost provider identity or acknowledged output: %+v", current)
	}
	for _, mutation := range []func() error{
		func() error { return database.BeginSlackReplyPost(ctx, org, chat.ID, first.ClaimToken) },
		func() error {
			return database.AdvanceSlackReply(ctx, org, chat.ID, first.ClaimToken, messageTS, digest)
		},
		func() error { return database.CompleteSlackReply(ctx, org, chat.ID, first.ClaimToken) },
		func() error { return database.ReleaseSlackReply(ctx, org, chat.ID, first.ClaimToken, time.Now()) },
		func() error {
			return database.RetrySlackReply(ctx, org, chat.ID, first.ClaimToken, time.Now(), "stale", true)
		},
	} {
		if err := mutation(); !errors.Is(err, slack.ErrReplyClaimLost) {
			t.Fatalf("superseded claim could write: %v", err)
		}
	}
	if err := database.AdvanceSlackReply(ctx, org, chat.ID, current.ClaimToken, "9.9", digest); !errors.Is(err, slack.ErrReplyClaimLost) {
		t.Fatalf("could replace provider message identity: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE slack_conversation SET channel_id = 'COTHER'
		WHERE org_id = $1 AND conversation_id = $2`, org, chat.ConversationID); err == nil {
		t.Fatal("could replace provider thread during delivery")
	}
	if err := database.DisconnectIntegration(ctx, ownerOf(t, org), org, integration); err != nil {
		t.Fatal(err)
	}
	if _, err := database.SlackReplySnapshot(ctx, org, current); !errors.Is(err, slack.ErrReplyClaimLost) {
		t.Fatalf("disconnected Integration could read Slack output: %v", err)
	}
	if err := database.CompleteSlackReply(ctx, org, chat.ID, current.ClaimToken); !errors.Is(err, slack.ErrReplyClaimLost) {
		t.Fatalf("revoked claim completed: %v", err)
	}
	if more, err := database.ClaimSlackReplies(ctx, 10, time.Minute); err != nil || len(more) != 0 {
		t.Fatalf("disconnected Integration still claims Slack deliveries: %+v: %v", more, err)
	}
}

func TestSlackConversationRetainsItsExactOriginatingThread(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	integration, err := connectSlack(t, database, organization,
		"Slack — originating workspace", slackInstallation("T-ORIGIN"))
	if err != nil {
		t.Fatalf("connecting Slack: %v", err)
	}
	outcome, err := database.RecordSlackMessage(context.Background(), organization,
		storage.SlackMessage{
			Integration: integration.ID, ContentDigest: randomDigest(t),
			Channel: "C-INCIDENT", Thread: "1710000000.1", MessageID: "1710000000.2",
			Subject: "checkout latency", AuthorID: "U-SRE", AuthorName: "On-call",
			Text: "why is checkout slow?",
		})
	if err != nil {
		t.Fatalf("recording the originating app mention: %v", err)
	}

	_, claim, err := database.ClaimNextAgentExecution(t.Context(), time.Minute)
	if err != nil || claim.ConversationID != outcome.Conversation {
		t.Fatalf("claiming the originating Slack Chat: %v", err)
	}
	_, origin, err := database.AgentToolScope(t.Context(), organization, claim)
	if err != nil {
		t.Fatalf("reading the Conversation origin: %v", err)
	}
	if origin == nil || origin.IntegrationID != integration.ID ||
		origin.Channel != "C-INCIDENT" || origin.Thread != "1710000000.1" {
		t.Fatalf("Conversation origin was not structurally retained: %+v", origin)
	}
}

func TestSlackMessageCannotBindAnotherOrganizationsIntegration(t *testing.T) {
	database, first := migratedDatabase(t)
	second := organization(t, "org-second")
	integration, err := connectSlack(t, database, first,
		"Slack — first", slackInstallation("T-FIRST"))
	if err != nil {
		t.Fatalf("connecting slack: %v", err)
	}

	_, err = database.RecordSlackMessage(context.Background(), second, storage.SlackMessage{
		Integration:   integration.ID,
		ContentDigest: randomDigest(t),
		Channel:       "C-SECOND",
		Thread:        "1700000002.1",
		Subject:       "must not cross the organization boundary",
		AuthorID:      "U-SECOND",
		Text:          "investigate",
	})
	if err == nil {
		t.Fatal("another Organization's Integration was accepted")
	}

	pool, poolErr := poolForTest(database, second)
	if poolErr != nil {
		t.Fatal(poolErr)
	}
	var conversations int
	if queryErr := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM conversation WHERE org_id = $1`, second.String()).
		Scan(&conversations); queryErr != nil {
		t.Fatal(queryErr)
	}
	if conversations != 0 {
		t.Fatalf("another Organization's Integration opened %d conversations", conversations)
	}
}

func TestAConversationOutsideSlackOwesNothing(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	ctx := context.Background()
	opened, err := database.OpenConversation(ctx, ownerOf(t, organization), organization,
		conversation.NewConversation{
			Source: conversation.SourceWeb, Title: "asked in the console",
			CreatedBy: "user-under-test",
		})
	if err != nil {
		t.Fatalf("opening a console conversation: %v", err)
	}
	if _, err := appendMessageForTest(database, ctx, ownerOf(t, organization), organization,
		opened.ID, conversation.NewMessage{
			Role:     conversation.RoleUser,
			AuthorID: "user-under-test", Text: "why is checkout failing?",
		}); err != nil {
		t.Fatalf("saying something: %v", err)
	}
	if _, _, err := openTurnForTest(database, ctx, organization, opened.ID, time.Hour); err != nil {
		t.Fatalf("opening its turn: %v", err)
	}

	claimed, err := database.ClaimSlackReplies(context.Background(), 10, time.Minute)
	if err != nil {
		t.Fatalf("claiming: %v", err)
	}
	if len(claimed) != 0 {
		t.Errorf("a console conversation owes a slack answer: %+v", claimed)
	}
}
