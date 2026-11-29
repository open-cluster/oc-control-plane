package storage_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestSlackAcceptanceBeforeIdentityPersistenceIsAtLeastOnce(t *testing.T) {
	for _, native := range []bool{true, false} {
		t.Run(fmt.Sprintf("native=%v", native), func(t *testing.T) {
			t.Parallel()
			var messages atomic.Int32
			database, org, id, worker := slackDelivery(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/chat.startStream" && !native {
					_, _ = io.WriteString(w, `{"ok":false,"error":"unknown_method"}`)
					return
				}
				if r.URL.Path == "/chat.startStream" || r.URL.Path == "/chat.postMessage" {
					_, _ = fmt.Fprintf(w, `{"ok":true,"ts":"1700000100.%d"}`, messages.Add(1))
					return
				}
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			ctx := context.Background()
			if err := seedInvestigationConclusion(ctx, database, org, id, conclusionSaying("durable answer")); err != nil {
				t.Fatal(err)
			}
			pool, err := poolForTest(database, org)
			if err != nil {
				t.Fatal(err)
			}
			barrier, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer barrier.Release()
			if _, err = barrier.Exec(ctx, `SELECT pg_advisory_lock(4868)`); err != nil {
				t.Fatal(err)
			}
			defer func() { _, _ = barrier.Exec(ctx, `SELECT pg_advisory_unlock(4868)`) }()
			if _, err = pool.Exec(ctx, `CREATE FUNCTION pause_slack_identity() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN IF OLD.stream_ts = '' AND NEW.stream_ts <> '' THEN PERFORM pg_advisory_xact_lock(4868); END IF; RETURN NEW; END $$;
				CREATE TRIGGER pause_slack_identity BEFORE UPDATE ON slack_reply FOR EACH ROW EXECUTE FUNCTION pause_slack_identity()`); err != nil {
				t.Fatal(err)
			}
			stop := runSlackWorker(t, worker)
			deadline := time.Now().Add(5 * time.Second)
			for {
				var blocked bool
				if err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'advisory')`).Scan(&blocked); err != nil {
					t.Fatal(err)
				}
				if blocked {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("identity persistence never reached the acceptance barrier")
				}
				time.Sleep(20 * time.Millisecond)
			}
			stop()
			if messages.Load() != 1 {
				t.Fatalf("provider accepted %d messages before interruption", messages.Load())
			}
			if _, err = barrier.Exec(ctx, `SELECT pg_advisory_unlock(4868)`); err != nil {
				t.Fatal(err)
			}
			if _, err = pool.Exec(ctx, `DROP TRIGGER pause_slack_identity ON slack_reply; DROP FUNCTION pause_slack_identity()`); err != nil {
				t.Fatal(err)
			}
			_, sequence, message, _, found, err := slackReplyStateForTest(database, ctx, org, id)
			if err != nil || !found || sequence != 0 || message != "" {
				t.Fatalf("interrupted identity was persisted: %d %q %v %v", sequence, message, found, err)
			}
			if _, err = pool.Exec(ctx, `UPDATE slack_reply SET leased_until = now() - interval '1 second' WHERE org_id = $1 AND investigation_id = $2`, org, id); err != nil {
				t.Fatal(err)
			}
			runSlackWorker(t, worker)
			deadline = time.Now().Add(5 * time.Second)
			for {
				status, _, message, _, _, readErr := slackReplyStateForTest(database, ctx, org, id)
				if readErr != nil {
					t.Fatal(readErr)
				}
				if status == storage.SlackReplyDelivered {
					if message != "1700000100.2" || messages.Load() != 2 {
						t.Fatalf("retry identity=%q accepted messages=%d", message, messages.Load())
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("replacement worker did not finish delivery")
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

func slackDelivery(t *testing.T, handler http.Handler) (*storage.Database, uuid.UUID, uuid.UUID, slack.Worker) {
	t.Helper()
	database, org := migratedDatabase(t)
	id, integration := aSlackTurn(t, database, org, "T1", "C1", "1700000000.1")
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
	return database, org, id, slack.Worker{Replies: database, Sealer: sealer, Client: slack.NewClient(vendor.URL),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Interval: 20 * time.Millisecond, Batch: 1}
}

func TestSlackRetriesTerminalCloseAfterCursorAdvanced(t *testing.T) {
	t.Parallel()
	var appends, stops atomic.Int32
	database, org, id, worker := slackDelivery(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/chat.appendStream" {
			appends.Add(1)
		}
		if r.URL.Path == "/chat.stopStream" && stops.Add(1) == 1 {
			_, _ = io.WriteString(w, `{"ok":false,"error":"temporary_failure"}`)
			return
		}
		_, _ = io.WriteString(w, `{"ok":true,"ts":"1700000100.1"}`)
	}))
	ctx := context.Background()
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE integration i SET verification_status = 'verified', verified_at = now()
		  FROM investigation v JOIN slack_conversation s USING (org_id, conversation_id)
		 WHERE v.org_id = $1 AND v.investigation_id = $2
		   AND i.org_id = s.org_id AND i.integration_id = s.integration_id`, org, id); err != nil {
		t.Fatal(err)
	}
	owner, claim, err := database.ClaimNextAgentExecution(ctx, time.Minute)
	if err != nil || owner != org || claim.InvestigationID != id {
		t.Fatalf("claim Slack Investigation: %v", err)
	}
	now := time.Now()
	run, err := database.BeginAgentToolRun(ctx, org, claim, investigation.ToolRun{
		Tool: "query_metrics", WindowFrom: now.Add(-time.Hour), WindowUntil: now,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.CompleteAgentToolRun(ctx, org, claim, investigation.ToolRun{
		ID: run, Outcome: investigation.RunSucceeded, Summary: "Checked the metrics.",
	}, nil); err != nil {
		t.Fatal(err)
	}
	conclusion := conclusionSaying("durable answer")
	if err := database.FinishAgentExecution(ctx, org, claim, storage.AgentExecutionCompleted,
		conclusion.Summary, &conclusion, investigation.Usage{}); err != nil {
		t.Fatal(err)
	}
	activity, err := database.Events(ctx, org, id, 0, 20)
	want := []investigation.EventType{
		investigation.EventStarted, investigation.EventToolStarted,
		investigation.EventToolCompleted, investigation.EventConcluded,
	}
	if err != nil || len(activity) != len(want) {
		t.Fatalf("Slack reply events = %+v: %v", activity, err)
	}
	for index, kind := range want {
		if activity[index].Type != kind {
			t.Fatalf("Slack reply event %d = %s, want %s", index, activity[index].Type, kind)
		}
	}
	runSlackWorker(t, worker)
	deadline := time.Now().Add(8 * time.Second)
	for {
		status, _, _, _, _, err := slackReplyStateForTest(database, ctx, org, id)
		if err != nil {
			t.Fatal(err)
		}
		if status == storage.SlackReplyDelivered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("terminal close did not recover: appends=%d stops=%d", appends.Load(), stops.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if appends.Load() != 1 || stops.Load() != 2 {
		t.Fatalf("acknowledged content repeated: appends=%d stops=%d", appends.Load(), stops.Load())
	}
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

func awaitSlackText(t *testing.T, sent <-chan string, expected string) {
	t.Helper()
	select {
	case text := <-sent:
		if !strings.Contains(text, expected) {
			t.Fatalf("Slack text %q lacks %q", text, expected)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("Slack did not receive %q at the flush cadence", expected)
	}
}

func TestSlackNonterminalPassesReleaseRecoveryLease(t *testing.T) {
	for _, initial := range []string{"empty", "held", "progress"} {
		t.Run(initial, func(t *testing.T) {
			t.Parallel()
			sent := make(chan string, 8)
			database, org, id, worker := slackDelivery(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				if r.URL.Path == "/chat.appendStream" {
					sent <- r.FormValue("markdown_text")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"ok":true,"ts":"1700000100.1"}`)
			}))
			ctx := context.Background()
			if initial != "empty" {
				event := investigation.Event{Type: investigation.EventStarted, Payload: map[string]any{}}
				if initial == "progress" {
					event = investigation.Event{Type: investigation.EventToolCompleted, Payload: map[string]any{"summary": "first batch"}}
				}
				if err := seedInvestigationEvent(ctx, database, org, id, event); err != nil {
					t.Fatal(err)
				}
			}
			runSlackWorker(t, worker)
			if initial == "progress" {
				awaitSlackText(t, sent, "first batch")
			} else {
				pool, err := poolForTest(database, org)
				if err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(4 * time.Second)
				for {
					var released bool
					if err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM slack_reply
						WHERE org_id = $1 AND investigation_id = $2 AND status = 1
						AND lease_owner IS NULL AND leased_until IS NULL AND next_attempt_at > now())`, org, id).Scan(&released); err != nil {
						t.Fatal(err)
					}
					if released {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("worker did not release the empty or held pass for its next flush")
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			if err := seedInvestigationEvent(ctx, database, org, id, investigation.Event{Type: investigation.EventToolCompleted, Payload: map[string]any{"summary": "next batch"}}); err != nil {
				t.Fatal(err)
			}
			awaitSlackText(t, sent, "next batch")
		})
	}
}
