package storage_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

const turnWindowLead = time.Hour

func TestProjectMembershipLockAllowsConversationRename(t *testing.T) {
	database, org, _ := twoOrganizationsInOneDatabase(t)
	principal := executionOwner(t, database, org)
	chat := openConversation(t, database, org, "")
	ctx := t.Context()

	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := dbgen.New(tx).LockOrganizationForMembershipChange(ctx, org); err != nil {
		t.Fatal(err)
	}

	// A conversation mutation must be able to write its audit event while Project access is locked.
	renameCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := database.UpdateConversation(renameCtx, principal, org, chat.ID, conversation.Changes{Title: "Checkout review"}); err != nil {
		t.Fatalf("rename while membership is locked: %v", err)
	}
}

func TestChatTitlesRequireTheAuthorsCurrentPermission(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		revoke string
	}{
		{
			name: "removed",
			revoke: `DELETE FROM organization_membership
				WHERE org_id = $1 AND user_id = $2`,
		},
		{
			name: "viewer",
			revoke: `UPDATE organization_membership SET role = 'viewer'
				WHERE org_id = $1 AND user_id = $2`,
		},
		{
			name: "disabled",
			revoke: `UPDATE app_user SET disabled_at = now()
				WHERE user_id = $2 AND EXISTS (SELECT 1 FROM organization_membership
				WHERE org_id = $1 AND user_id = $2)`,
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			database, org, _ := twoOrganizationsInOneDatabase(t)
			principal := executionOwner(t, database, org)
			chat := openConversation(t, database, org, "")
			ctx := t.Context()
			const question = "Why did checkout retries increase?"
			if _, err := database.AdmitAgentChat(ctx, principal, org, chat.ID, uuid.New(), conversation.NewMessage{Text: question}); err != nil {
				t.Fatal(err)
			}
			if input, err := database.PrepareChatTitle(ctx, org, chat.ID); err != nil || input != question {
				t.Fatalf("authorized title input = %q: %v", input, err)
			}
			pool, err := poolForTest(database, org)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, scenario.revoke, org, principal.UserID()); err != nil {
				t.Fatal(err)
			}
			if input, err := database.PrepareChatTitle(ctx, org, chat.ID); !errors.Is(err, authz.ErrNotAMember) || input != "" {
				t.Fatalf("unauthorized title preparation returned %q: %v", input, err)
			}
			if err := database.SetAutomaticChatTitle(ctx, org, chat.ID, question, "Checkout retries"); !errors.Is(err, authz.ErrNotAMember) {
				t.Fatalf("unauthorized late title publication = %v", err)
			}
			got, err := database.WebConversation(ctx, org, chat.ID)
			if err != nil || got.Title != question {
				t.Fatalf("unauthorized title changed fallback to %q: %v", got.Title, err)
			}
		})
	}
}

func TestChatAdmissionSavesFallbackAndPreservesChosenTitles(t *testing.T) {
	database, org, other := twoOrganizationsInOneDatabase(t)
	principal := executionOwner(t, database, org)
	chat := openConversation(t, database, org, "")
	ctx := t.Context()
	messageID := uuid.New()
	question := strings.Repeat("Context ", 12) + "Why did checkout retries increase?"
	accepted, err := database.AdmitAgentChat(ctx, principal, org, chat.ID, messageID, conversation.NewMessage{Text: question})
	if err != nil {
		t.Fatal(err)
	}
	got, err := database.WebConversation(ctx, org, chat.ID)
	if err != nil || got.Title != strings.TrimSpace(question[:72]) || accepted.Status != "queued" {
		t.Fatalf("queued Chat fallback = %q, status %q: %v", got.Title, accepted.Status, err)
	}
	fallback := got.Title
	if input, err := database.PrepareChatTitle(ctx, org, chat.ID); err != nil || input != question {
		t.Fatalf("full title input = %q: %v", input, err)
	}
	if input, err := database.PrepareChatTitle(ctx, other, chat.ID); err != nil || input != "" {
		t.Fatalf("another Organization read title input: %q, %v", input, err)
	}
	if err := database.UpdateConversation(ctx, principal, org, chat.ID, conversation.Changes{Title: "My checkout review"}); err != nil {
		t.Fatal(err)
	}
	replayed, err := database.AdmitAgentChat(ctx, principal, org, chat.ID, messageID, conversation.NewMessage{Text: question})
	if err != nil || replayed.ID != accepted.ID {
		t.Fatalf("replayed admission = %+v: %v", replayed, err)
	}
	if err := database.SetAutomaticChatTitle(ctx, org, chat.ID, fallback, "Generated checkout title"); err != nil {
		t.Fatal(err)
	}
	got, err = database.WebConversation(ctx, org, chat.ID)
	if err != nil || got.Title != "My checkout review" {
		t.Fatalf("late title or repeated admission replaced manual title = %q: %v", got.Title, err)
	}
	if input, err := database.PrepareChatTitle(ctx, org, chat.ID); err != nil || input != "" {
		t.Fatalf("manually named Chat requested another title: %q, %v", input, err)
	}
}

func twoOrganizationsInOneDatabase(
	t *testing.T,
) (*storage.Database, uuid.UUID, uuid.UUID) {
	t.Helper()

	database := openDatabaseForTest(t, postgresDSN(t))
	if _, err := migrateTestDatabase(database, context.Background()); err != nil {
		t.Fatalf("migrating: %v", err)
	}
	first, second := organization(t, "org-a"), organization(t, "org-b")
	ensureTestOrganization(t, database, first)
	ensureTestOrganization(t, database, second)
	return database, first, second
}

func openConversation(
	t *testing.T, database *storage.Database, organization uuid.UUID,
	subject string,
) conversation.Conversation {
	t.Helper()

	opened, err := database.OpenConversation(context.Background(),
		ownerOf(t, organization), organization, conversation.NewConversation{
			Source: conversation.SourceWeb, Title: subject,
			CreatedBy: "user-under-test",
		})
	if err != nil {
		t.Fatalf("opening a conversation: %v", err)
	}
	return opened
}

func say(
	t *testing.T, database *storage.Database, organization uuid.UUID,
	id uuid.UUID, text string,
) conversation.Message {
	t.Helper()

	said, err := appendMessageForTest(database, context.Background(),
		ownerOf(t, organization), organization, id, conversation.NewMessage{
			Role:     conversation.RoleUser,
			AuthorID: "user-under-test", AuthorName: "Test Operator", Text: text,
		})
	if err != nil {
		t.Fatalf("appending a message: %v", err)
	}
	return said
}

func TestAnotherOrganizationsConversationIsNotFound(t *testing.T) {
	t.Parallel()

	database, mine, theirs := twoOrganizationsInOneDatabase(t)
	opened := openConversation(t, database, mine, "checkout is slow")

	if _, err := database.WebConversation(context.Background(), theirs, opened.ID); !errors.Is(err, conversation.ErrUnknown) {
		t.Errorf("reading Conversation metadata across Organizations returned %v", err)
	}
	if _, _, err := openTurnForTest(database, context.Background(), theirs, opened.ID,
		turnWindowLead); !errors.Is(err, conversation.ErrUnknown) {
		t.Errorf("opening a turn across tenants answered %v", err)
	}
	if _, err := appendMessageForTest(database, context.Background(), ownerOf(t, theirs), theirs,
		opened.ID, conversation.NewMessage{
			Role:     conversation.RoleUser,
			AuthorID: "somebody-else", Text: "what is this about?",
		}); !errors.Is(err, conversation.ErrUnknown) {
		t.Errorf("saying something into another tenant's conversation answered %v", err)
	}
}

func TestTheConversationListingNarrowsServerSide(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	viewer := ownerOf(t, organization)
	checkout := openConversation(t, database, organization, "checkout is slow")
	openConversation(t, database, organization, "payments are failing")
	openConversation(t, database, organization, "checkout returns 500")

	listed, err := database.QueryConversations(context.Background(),
		viewer, organization, conversation.Page{Search: "CHECKOUT"})
	if err != nil {
		t.Fatalf("searching: %v", err)
	}
	if len(listed.Conversations) != 2 {
		t.Errorf("%d conversations matched %q, want 2", len(listed.Conversations),
			"CHECKOUT")
	}

	listed, err = database.QueryConversations(context.Background(),
		viewer, organization,
		conversation.Page{Search: "checkout", Limit: 1})
	if err != nil {
		t.Fatalf("searching one page: %v", err)
	}
	if len(listed.Conversations) != 1 || listed.Next == "" {
		t.Fatalf("page one = %d conversations, next=%q", len(listed.Conversations),
			listed.Next)
	}
	first := listed.Conversations[0].ID
	if _, err := database.QueryConversations(t.Context(), ownerOf(t, organization), organization,
		conversation.Page{Search: "checkout", After: listed.Next}); !errors.Is(err, conversation.ErrBadCursor) {
		t.Fatalf("cursor from another member = %v", err)
	}
	listed, err = database.QueryConversations(context.Background(),
		viewer, organization,
		conversation.Page{Search: "checkout", Limit: 1, After: listed.Next})
	if err != nil {
		t.Fatalf("resuming: %v", err)
	}
	if len(listed.Conversations) != 1 || listed.Conversations[0].ID == first {
		t.Errorf("page two = %+v; a cursor must resume the narrowed order",
			listed.Conversations)
	}
	if listed.Conversations[0].ID != checkout.ID && first != checkout.ID {
		t.Errorf("neither page carried the conversation the search was for")
	}
}

func TestConversationListingAppliesAscendingSortAcrossPages(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	viewer := ownerOf(t, organization)
	first := openConversation(t, database, organization, "first")
	second := openConversation(t, database, organization, "second")

	page, err := database.QueryConversations(context.Background(), viewer,
		organization, conversation.Page{Limit: 1, Sort: "lastActivityAt"})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Conversations) != 1 || page.Conversations[0].ID != first.ID || page.Next == "" {
		t.Fatalf("first page = %+v", page)
	}
	if _, err = database.QueryConversations(context.Background(), viewer,
		organization, conversation.Page{
			Limit: 1, Sort: "lastActivityAt", Descending: true, After: page.Next,
		}); !errors.Is(err, conversation.ErrBadCursor) {
		t.Fatalf("cursor reused with another order = %v, want ErrBadCursor", err)
	}
	page, err = database.QueryConversations(context.Background(), viewer,
		organization, conversation.Page{Limit: 1, Sort: "lastActivityAt", After: page.Next})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Conversations) != 1 || page.Conversations[0].ID != second.ID {
		t.Fatalf("second page = %+v", page)
	}
}

func TestFreshSchemaOmitsTheRetiredSamplerIndex(t *testing.T) {
	t.Parallel()
	database, organization := migratedDatabase(t)
	pool, err := poolForTest(database, organization)
	if err != nil {
		t.Fatal(err)
	}
	var exists bool
	err = pool.QueryRow(context.Background(), `SELECT EXISTS (
		SELECT 1 FROM pg_indexes WHERE schemaname='public'
		AND indexname='conversation_message_person_history_idx')`).Scan(&exists)
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("retired fixed-position sampler index still exists")
	}
}

func TestProviderConversationRequiresAnIntactOriginBinding(t *testing.T) {
	database, org, other := twoOrganizationsInOneDatabase(t)
	ctx := context.Background()
	browser := openConversation(t, database, org, "browser question")
	web, err := database.AdmitAgentChat(ctx, executionOwner(t, database, org), org, browser.ID, uuid.New(),
		conversation.NewMessage{Text: "browser question"})
	if err != nil {
		t.Fatal(err)
	}
	webClaim, err := database.ClaimAgentExecution(ctx, org, web.ID, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, origin, err := database.AgentToolScope(ctx, org, webClaim); err != nil || origin != nil {
		t.Fatalf("browser origin=%+v err=%v", origin, err)
	}
	integration, err := connectSlack(t, database, org, "Slack", slackInstallation("TORIGIN"))
	if err != nil {
		t.Fatal(err)
	}
	chat, err := database.RecordSlackMessage(ctx, org, storage.SlackMessage{
		Integration: integration.ID, ContentDigest: randomDigest(t), Channel: "CORIGIN", Thread: "1.0", MessageID: "1.0",
		Subject: "origin", AuthorID: "UORIGIN", Text: "question",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, claim, err := database.ClaimNextAgentExecution(ctx, time.Minute)
	if err != nil || claim.ConversationID != chat.Conversation {
		t.Fatalf("claiming Slack Chat for its Conversation: %v", err)
	}
	_, origin, err := database.AgentToolScope(ctx, org, claim)
	if err != nil || origin == nil || origin.IntegrationID != integration.ID || origin.Channel != "CORIGIN" || origin.Thread != "1.0" {
		t.Fatalf("verified origin=%+v err=%v", origin, err)
	}
	if _, _, err := database.AgentToolScope(ctx, other, claim); !errors.Is(err, storage.ErrAgentLeaseLost) {
		t.Fatal("another Organization could resolve the origin")
	}
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE conversation_message RENAME TO unavailable_history`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.AgentToolScope(ctx, org, claim); err == nil {
		t.Fatal("Tool scope resolved without the admitted Message")
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE unavailable_history RENAME TO conversation_message`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM slack_reply WHERE org_id = $1 AND execution_id = $2`, org, claim.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM slack_conversation WHERE org_id = $1 AND conversation_id = $2`,
		org, chat.Conversation); err != nil {
		t.Fatal(err)
	}
	if _, origin, err := database.AgentToolScope(ctx, org, claim); !errors.Is(err, storage.ErrAgentToolRunUnavailable) {
		t.Fatalf("missing provider binding became unrestricted origin: %+v", origin)
	}
}

func TestAuthenticatedAppendRefusesSlackConversationWithoutSideEffects(t *testing.T) {
	database, org, _ := twoOrganizationsInOneDatabase(t)
	ctx := context.Background()
	integration, err := connectSlack(t, database, org, "Slack", slackInstallation("TREFUSE"))
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := database.RecordSlackMessage(ctx, org, storage.SlackMessage{
		Integration: integration.ID, ContentDigest: randomDigest(t),
		Channel: "CREFUSE", Thread: "1.0", Subject: "Slack only",
		AuthorID: "USLACK", AuthorName: "Slack User", Text: "first",
	})
	if err != nil {
		t.Fatal(err)
	}

	principal := ownerOf(t, org)
	_, err = database.AdmitAgentChat(ctx, principal, org, recorded.Conversation, uuid.New(),
		conversation.NewMessage{Text: "must not cross sources"})
	if !errors.Is(err, conversation.ErrUnknown) {
		t.Fatalf("authenticated append error = %v, want source mismatch", err)
	}

	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	var messages, turns, audits int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM conversation_message WHERE org_id = $1 AND conversation_id = $2),
		(SELECT count(*) FROM investigation WHERE org_id = $1 AND conversation_id = $2),
		(SELECT count(*) FROM audit_event WHERE org_id = $1 AND action = 'conversation.message-sent' AND target_id = $2::text)`,
		org, recorded.Conversation).Scan(&messages, &turns, &audits); err != nil {
		t.Fatal(err)
	}
	if messages != 1 || turns != 0 || audits != 1 {
		t.Fatalf("refused append persisted messages=%d turns=%d audits=%d", messages, turns, audits)
	}
}

func TestConcurrentSlackMessagesCreateOneThreadAndOneExecutionPerMessage(t *testing.T) {
	database, org, _ := twoOrganizationsInOneDatabase(t)
	ctx := t.Context()
	integration, err := connectSlack(t, database, org, "Slack", slackInstallation("TCONCURRENT"))
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 4)
	for _, id := range []string{"1.0", "2.0", "1.0", "2.0"} {
		input := storage.SlackMessage{
			Integration: integration.ID, ContentDigest: randomDigest(t), Channel: "CRACE", Thread: "1.0",
			MessageID: id, AuthorID: "URACE", Subject: "Concurrent Slack Chat", Text: "What changed?",
		}
		go func() {
			<-start
			_, err := database.RecordSlackMessage(ctx, org, input)
			results <- err
		}()
	}
	close(start)
	for range 4 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	var chats, messages, executions, investigations int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM conversation WHERE org_id = $1),
		(SELECT count(*) FROM conversation_message WHERE org_id = $1),
		(SELECT count(*) FROM agent_execution WHERE org_id = $1 AND conversation_id IS NOT NULL),
		(SELECT count(*) FROM investigation WHERE org_id = $1)`, org).
		Scan(&chats, &messages, &executions, &investigations); err != nil ||
		chats != 1 || messages != 2 || executions != 2 || investigations != 0 {
		t.Fatalf("parallel admission counts = %d Conversations, %d Messages, %d Chat executions, %d Investigations: %v",
			chats, messages, executions, investigations, err)
	}
}

func TestSlackQueueCapacityPreservesDeduplicationAndRetry(t *testing.T) {
	database, org, _ := twoOrganizationsInOneDatabase(t)
	ctx := context.Background()
	integration, err := connectSlack(t, database, org, "Slack", slackInstallation("TQUEUE"))
	if err != nil {
		t.Fatal(err)
	}
	said := storage.SlackMessage{Integration: integration.ID, ContentDigest: randomDigest(t),
		Channel: "CQUEUE", Thread: "1.0", MessageID: "1.0", Subject: "queue", AuthorID: "UQUEUE", Text: "first"}
	_, err = database.RecordSlackMessage(ctx, org, said)
	if err != nil {
		t.Fatal(err)
	}
	chat := openConversation(t, database, org, "web backlog")
	principal := ownerOf(t, org)
	for range 99 {
		if _, err := database.AdmitAgentChat(ctx, principal, org, chat.ID, uuid.New(),
			conversation.NewMessage{Text: "queued"}); err != nil {
			t.Fatal(err)
		}
	}
	if outcome, err := database.RecordSlackMessage(ctx, org, said); err != nil || !outcome.Duplicate {
		t.Fatalf("duplicate at capacity: %+v, %v", outcome, err)
	}
	said.ContentDigest = randomDigest(t)
	said.MessageID = "2.0"
	said.Text = "retry after capacity is available"
	if _, err := database.RecordSlackMessage(ctx, org, said); !errors.Is(err, conversation.ErrQueueFull) {
		t.Fatalf("new Message at capacity: %v", err)
	}
	if _, _, err := database.ClaimNextAgentExecution(ctx, time.Minute); err != nil {
		t.Fatalf("claiming queued Chat: %v", err)
	}
	if outcome, err := database.RecordSlackMessage(ctx, org, said); err != nil || outcome.Duplicate {
		t.Fatalf("retry after refusal: %+v, %v", outcome, err)
	}
}

func TestAtomicMessageAppendRollsBackDatabaseFailures(t *testing.T) {
	for _, table := range []string{"audit_event", "agent_execution"} {
		t.Run(table, func(t *testing.T) {
			database, org, _ := twoOrganizationsInOneDatabase(t)
			ctx := context.Background()
			chat := openConversation(t, database, org, "rollback")
			pool, err := poolForTest(database, org)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_queue_write() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'injected failure'; END $$;
				CREATE TRIGGER reject_queue_write BEFORE INSERT ON `+table+`
				FOR EACH ROW EXECUTE FUNCTION reject_queue_write()`); err != nil {
				t.Fatal(err)
			}
			_, err = database.AdmitAgentChat(ctx, ownerOf(t, org), org, chat.ID, uuid.New(),
				conversation.NewMessage{Text: "must roll back"})
			if err == nil {
				t.Fatal("injected database failure was reported as acceptance")
			}
			messages, err := database.ConversationMessages(ctx, org, chat.ID, 50, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(messages.Messages) != 0 {
				t.Fatalf("partial transaction persisted: messages=%+v", messages)
			}
		})
	}
}

func TestQueuedMessageAdmissionIsAtomicAcrossConversations(t *testing.T) {
	database, org, other := twoOrganizationsInOneDatabase(t)
	ctx := context.Background()
	chats := []conversation.Conversation{
		openConversation(t, database, org, "first"), openConversation(t, database, org, "second"),
	}
	principal := ownerOf(t, org)
	for i := range 99 {
		if _, err := database.AdmitAgentChat(ctx, principal, org, chats[i%2].ID, uuid.New(),
			conversation.NewMessage{Text: fmt.Sprintf("queued %d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, chat := range chats {
		go func() {
			<-start
			_, err := database.AdmitAgentChat(ctx, principal, org, chat.ID, uuid.New(),
				conversation.NewMessage{Text: "last available slot"})
			results <- err
		}()
	}
	close(start)
	accepted, refused := 0, 0
	for range 2 {
		switch err := <-results; {
		case err == nil:
			accepted++
		case errors.Is(err, conversation.ErrQueueFull):
			refused++
		default:
			t.Fatal(err)
		}
	}
	if accepted != 1 || refused != 1 {
		t.Fatalf("accepted=%d refused=%d; want one of each", accepted, refused)
	}
	otherChat := openConversation(t, database, other, "unaffected Organization")
	if _, err := database.AdmitAgentChat(ctx, ownerOf(t, other), other, otherChat.ID, uuid.New(),
		conversation.NewMessage{Text: "still accepted"}); err != nil {
		t.Fatal(err)
	}
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	var queued int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM conversation_message
		WHERE org_id = $1 AND client_message_id IS NOT NULL AND role = 1`, org).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued != 100 {
		t.Fatalf("persisted queued Messages = %d, want 100", queued)
	}
}
