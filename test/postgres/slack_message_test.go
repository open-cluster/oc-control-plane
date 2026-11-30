package storage_test

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestSlackFirstPostRetriesWhenTheConnectionWasNeverEstablished(t *testing.T) {
	database, org := migratedDatabase(t)
	chat, integration := completeSlackChat(t, database, org)
	var posts atomic.Int32
	healthy := slackDeliveryWorker(t, database, org, integration, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat.postMessage" {
			t.Errorf("unexpected Slack call %s", r.URL.Path)
		}
		posts.Add(1)
		_, _ = io.WriteString(w, `{"ok":true,"ts":"2.0"}`)
	}))
	unreachable := healthy
	unreachable.Client = slack.NewClient("http://127.0.0.1:1")
	stop := runSlackWorker(t, unreachable)
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		var status, attempts int
		var started bool
		var note string
		err := pool.QueryRow(ctx, `SELECT status, attempts, posting_started, note FROM slack_reply
			WHERE org_id = $1 AND reply_id = $2`, org, chat.ID).Scan(&status, &attempts, &started, &note)
		if err != nil {
			t.Fatal(err)
		}
		if attempts > 0 {
			if status != storage.SlackReplyPending || started || note != "Slack reply was not sent" {
				t.Fatalf("a failed dial must leave a retryable first post, got status=%d posting_started=%t note=%q", status, started, note)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the failed dial was not settled")
		case <-time.After(20 * time.Millisecond):
		}
	}
	stop()
	runSlackWorker(t, healthy)
	awaitSlackReply(t, database, org, chat.ID, storage.SlackReplyDelivered, "2.0")
	if posts.Load() != 1 {
		t.Fatalf("Slack received %d posts, want 1", posts.Load())
	}
}

func TestSlackFirstPostPersistsProviderRetryAfter(t *testing.T) {
	database, org := migratedDatabase(t)
	chat, integration := completeSlackChat(t, database, org)
	posted := make(chan struct{}, 1)
	worker := slackDeliveryWorker(t, database, org, integration, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat.postMessage" {
			t.Errorf("unexpected Slack call %s", r.URL.Path)
		}
		w.Header().Set("Retry-After", "900")
		w.WriteHeader(http.StatusTooManyRequests)
		select {
		case posted <- struct{}{}:
		default:
			t.Error("Slack received a second post during its rate limit")
		}
	}))
	runSlackWorker(t, worker)
	select {
	case <-posted:
	case <-time.After(5 * time.Second):
		t.Fatal("Slack did not receive the first post")
	}
	awaitSlackReply(t, database, org, chat.ID, storage.SlackReplyPending, "")
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	var honorsRetryAfter bool
	if err := pool.QueryRow(t.Context(), `SELECT next_attempt_at >= updated_at + interval '899 seconds' AND NOT posting_started
		FROM slack_reply WHERE org_id = $1 AND reply_id = $2`, org, chat.ID).Scan(&honorsRetryAfter); err != nil {
		t.Fatal(err)
	}
	if !honorsRetryAfter {
		t.Fatal("the next attempt was scheduled before Slack's Retry-After")
	}
}

func TestSlackAcceptanceBeforeIdentityPersistenceDoesNotDuplicate(t *testing.T) {
	database, org := migratedDatabase(t)
	ctx := t.Context()
	chat, integration := completeSlackChat(t, database, org)
	var posts atomic.Int32
	accepted := make(chan struct{}, 1)
	worker := slackDeliveryWorker(t, database, org, integration, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat.postMessage" {
			t.Errorf("unexpected Slack call %s", r.URL.Path)
		}
		posts.Add(1)
		_, _ = io.WriteString(w, `{"ok":true,"ts":"2.0"}`)
		select {
		case accepted <- struct{}{}:
		default:
		}
	}))
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `
		CREATE SEQUENCE attempted_slack_identity;
		CREATE FUNCTION refuse_slack_identity() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN IF NEW.stream_ts <> '' THEN
		PERFORM nextval('attempted_slack_identity');
		RAISE EXCEPTION 'interrupted persistence';
	END IF; RETURN NEW; END $$;
		CREATE TRIGGER refuse_slack_identity BEFORE UPDATE ON slack_reply FOR EACH ROW EXECUTE FUNCTION refuse_slack_identity()`); err != nil {
		t.Fatal(err)
	}
	stop := runSlackWorker(t, worker)
	select {
	case <-accepted:
	case <-time.After(8 * time.Second):
		t.Fatal("Slack did not accept the initial post")
	}
	persistCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		var attempted bool
		if err := pool.QueryRow(persistCtx, `SELECT is_called FROM attempted_slack_identity`).Scan(&attempted); err != nil {
			t.Fatalf("worker did not attempt to store Slack's message timestamp: %v", err)
		}
		if attempted {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	tag, err := pool.Exec(ctx, `UPDATE slack_reply SET leased_until = now() - interval '1 second'
		WHERE org_id = $1 AND reply_id = $2 AND posting_started AND stream_ts = ''`, org, chat.ID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("could not expire the interrupted delivery lease: %v", err)
	}
	runSlackWorker(t, worker)
	awaitSlackReply(t, database, org, chat.ID, storage.SlackReplyFailed, "")
	var status, note string
	if err := pool.QueryRow(ctx, `SELECT e.status, r.note FROM agent_execution e JOIN slack_reply r USING (org_id, execution_id)
		WHERE r.org_id = $1 AND r.reply_id = $2`, org, chat.ID).Scan(&status, &note); err != nil {
		t.Fatal(err)
	}
	if status != "completed" || posts.Load() != 1 || note != "Slack post outcome unknown" {
		t.Fatalf("execution status=%q Slack posts=%d delivery note=%q", status, posts.Load(), note)
	}
}

func slackDeliveryWorker(t *testing.T, database *storage.Database, org, integration uuid.UUID, handler http.Handler) slack.Worker {
	t.Helper()
	material := make([]byte, seal.KeyLength)
	if _, err := rand.Read(material); err != nil {
		t.Fatal(err)
	}
	sealer, err := seal.New(material)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := sealer.Seal("test-slack-credential", integrations.CredentialBinding(integration))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(context.Background(), `UPDATE integration SET credential_sealed = $3
		WHERE org_id = $1 AND integration_id = $2`, org, integration, sealed); err != nil {
		t.Fatal(err)
	}
	vendor := httptest.NewServer(handler)
	t.Cleanup(vendor.Close)
	return slack.Worker{Replies: database, Sealer: sealer, Client: slack.NewClient(vendor.URL),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Interval: 20 * time.Millisecond, Batch: 1}
}

func TestLegacySlackStreamDrainsThroughTheSameUpdatePath(t *testing.T) {
	ctx := t.Context()
	dsn := postgresDSN(t)
	conn := baselineDatabase(t, ctx, dsn)
	defer func() { _ = conn.Close(context.Background()) }()
	applyMigrationsBefore(t, conn, "0019_")
	database := openDatabaseForTest(t, dsn)
	org := uuid.MustParse(testOrganization)
	ensureTestOrganization(t, database, org)
	installed, err := connectSlack(t, database, org, "Legacy Slack", slackInstallation("TLEGACY"))
	if err != nil {
		t.Fatal(err)
	}
	conversationID := uuid.New()
	if _, err := conn.Exec(ctx, `WITH opened AS (
		INSERT INTO conversation (org_id, conversation_id, source, title)
		VALUES ($1, $2, 'slack', 'Historical turn') RETURNING org_id, conversation_id
	), bound AS (
		INSERT INTO slack_conversation (org_id, conversation_id, integration_id, channel_id, thread_ts)
		SELECT org_id, conversation_id, $3, 'CLEGACY', '1.0' FROM opened RETURNING org_id, conversation_id
	)
	INSERT INTO conversation_message (org_id, conversation_id, sequence, role, author_id, text, provider_message_id,
		window_from, window_until)
	SELECT org_id, conversation_id, 1, 1, 'ULEGACY', 'What happened?', '1.0', now() - interval '1 hour', now()
	FROM bound`, org, conversationID, installed.ID); err != nil {
		t.Fatal(err)
	}
	turn, opened, err := openTurnForTest(database, ctx, org, conversationID, time.Hour)
	if err != nil || !opened {
		t.Fatalf("seed legacy turn: %v", err)
	}
	if err := seedInvestigationConclusion(ctx, database, org, turn.InvestigationID,
		investigation.Conclusion{Status: investigation.Inconclusive, Summary: "Stored legacy answer."}); err != nil {
		t.Fatal(err)
	}
	if err := seedInvestigationEvent(ctx, database, org, turn.InvestigationID, investigation.Event{
		Type: investigation.EventProgress, Payload: map[string]any{"text": "Historical progress"},
	}); err != nil {
		t.Fatal(err)
	}
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO slack_reply
		(org_id, conversation_id, investigation_id, stream_ts, native, status, last_sequence, leased_until, lease_owner, updated_at)
		VALUES ($1, $2, $3, '2.0', true, 2, 10, now() - interval '1 second', gen_random_uuid(), now())`,
		org, conversationID, turn.InvestigationID); err != nil {
		t.Fatal(err)
	}
	var historicalEvents int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM investigation_event WHERE org_id = $1 AND investigation_id = $2`,
		org, turn.InvestigationID).Scan(&historicalEvents); err != nil || historicalEvents == 0 {
		t.Fatalf("seeded %d historical events: %v", historicalEvents, err)
	}
	if _, err := database.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var stops, updates atomic.Int32
	worker := slackDeliveryWorker(t, database, org, installed.ID, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		if r.PostFormValue("channel") != "CLEGACY" || r.PostFormValue("ts") != "2.0" {
			t.Errorf("legacy reply was retargeted: %s", r.URL.Path)
		}
		switch r.URL.Path {
		case "/chat.stopStream":
			if stops.Add(1) == 1 {
				_, _ = io.WriteString(w, `{"ok":false,"error":"temporary_failure"}`)
				return
			}
		case "/chat.update":
			updates.Add(1)
			if r.PostFormValue("text") != "Stored legacy answer." {
				t.Error("legacy delivery omitted the committed summary")
			}
		default:
			t.Errorf("legacy delivery opened another reply: %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"ok":true,"ts":"2.0"}`)
	}))
	runSlackWorker(t, worker)
	awaitSlackReply(t, database, org, turn.InvestigationID, storage.SlackReplyDelivered, "2.0")
	var retained int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM investigation_event
		WHERE org_id = $1 AND investigation_id = $2`, org, turn.InvestigationID).Scan(&retained); err != nil {
		t.Fatal(err)
	}
	if retained != historicalEvents || stops.Load() != 2 || updates.Load() != 1 {
		t.Fatalf("historical events=%d legacy closes=%d updates=%d", retained, stops.Load(), updates.Load())
	}
}

func applyMigrationsBefore(t *testing.T, conn *pgx.Conn, before string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "internal", "store", "postgres", "migrations", "*.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("find PostgreSQL migrations: %v", err)
	}
	for _, file := range files {
		version := strings.TrimSuffix(filepath.Base(file), ".sql")
		if strings.HasPrefix(version, "0001_") {
			continue
		}
		if strings.HasPrefix(version, before) {
			return
		}
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = conn.Exec(t.Context(), string(body)); err != nil {
			t.Fatalf("apply %s: %v", version, err)
		}
		if _, err = conn.Exec(t.Context(), "INSERT INTO schema_migration(version) VALUES ($1)", version); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("no migration matching %s", before)
}

func runSlackWorker(t *testing.T, worker slack.Worker) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); worker.Run(ctx) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func awaitSlackReply(t *testing.T, database *storage.Database, org, id uuid.UUID, status int, ts string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	for {
		var gotStatus int
		var gotTS string
		err := pool.QueryRow(ctx, `SELECT status, stream_ts FROM slack_reply WHERE org_id = $1 AND reply_id = $2`,
			org, id).Scan(&gotStatus, &gotTS)
		if err == nil && gotStatus == status && gotTS == ts {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Slack delivery status=%d timestamp=%q: %v", gotStatus, gotTS, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
