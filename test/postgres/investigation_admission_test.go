package storage_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestInvestigationFilterUsesRetainedLifecycleWithoutAnExecution(t *testing.T) {
	database, org, other := twoOrganizationsInOneDatabase(t)
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	_, err = pool.Exec(t.Context(), `
		INSERT INTO investigation (org_id, investigation_id, subject, window_from, window_until, status, concluded_at, conclusion)
		VALUES ($1, $2, 'Checkout', now(), now(), 2, now(), '{"status":"inconclusive"}'),
		       ($3, gen_random_uuid(), 'Checkout', now(), now(), 2, now(), '{}')`, org, id, other)
	if err != nil {
		t.Fatal(err)
	}
	list, err := database.QueryInvestigations(t.Context(), ownerOf(t, org), org, investigation.Query{
		Search: "CHECKOUT", Status: investigation.StatusConcluded,
	})
	if err != nil || len(list.Investigations) != 1 {
		t.Fatalf("retained investigations = %+v, err = %v", list, err)
	}
	got := list.Investigations[0]
	if got.ID != id || got.Status != "concluded" || got.ConclusionStatus != "inconclusive" {
		t.Fatalf("retained investigation = %+v", got)
	}
}

func TestCreateInvestigationEnforcesBacklogAtomically(t *testing.T) {
	database, organization, _ := twoOrganizationsInOneDatabase(t)
	principal := ownerOf(t, organization)
	wanted := investigation.NewInvestigation{
		Subject:    "service",
		WindowFrom: time.Now().Add(-time.Hour), WindowUntil: time.Now(),
	}

	start := make(chan struct{})
	errorsSeen := make(chan error, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	for range 2 {
		go func() {
			ready.Done()
			<-start
			_, err := database.CreateInvestigation(context.Background(), principal, organization, wanted, 1)
			errorsSeen <- err
		}()
	}
	ready.Wait()
	close(start)

	accepted, refused := 0, 0
	for range 2 {
		err := <-errorsSeen
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, investigation.ErrQueueFull):
			refused++
		default:
			t.Fatalf("CreateInvestigation: %v", err)
		}
	}
	if accepted != 1 || refused != 1 {
		t.Fatalf("accepted=%d refused=%d, want one of each", accepted, refused)
	}
}

func TestConversationRefusesOverlappingInvestigations(t *testing.T) {
	database, organization := migratedDatabase(t)
	opened := openConversation(t, database, organization, "checkout is slow")
	principal := ownerOf(t, organization)
	request := investigation.NewInvestigation{
		ConversationID: opened.ID,
		Subject:        "checkout connection pool",
		WindowFrom:     time.Now().Add(-time.Hour),
		WindowUntil:    time.Now(),
	}
	if _, err := database.CreateInvestigation(t.Context(), principal, organization, request, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := database.CreateInvestigation(t.Context(), principal, organization, request, 10); !errors.Is(err, investigation.ErrConversationBusy) {
		t.Fatalf("duplicate active Investigation returned %v, want a conflict", err)
	}
}

func awaitInvestigationAdmissionWaiters(t *testing.T, ctx context.Context, pool *pgxpool.Pool, wanted int) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event = 'advisory'
			AND query LIKE '%pg_advisory_xact_lock(hashtextextended%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting == wanted {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("admission waiters=%d, want %d: %v", waiting, wanted, ctx.Err())
		}
	}
}

func TestInvestigationCancellationIsTerminalAttributedAndAudited(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	opened := openConversation(t, database, organization, "checkout is slow")
	say(t, database, organization, opened.ID, "what changed?")
	turn, took, err := openTurnForTest(database, context.Background(), organization, opened.ID, turnWindowLead)
	if err != nil || !took {
		t.Fatalf("opening the investigation: took=%v error=%v", took, err)
	}
	principal := ownerOf(t, organization)
	ended, err := database.CancelInvestigation(context.Background(), principal, organization, turn.ID)
	if err != nil {
		t.Fatalf("cancelling the investigation: %v", err)
	}
	if ended.Status != investigation.StatusCancelled {
		t.Fatalf("investigation status = %s, want cancelled", ended.Status)
	}
	snapshot, err := database.InvestigationExecutionSnapshot(t.Context(), organization, turn.ID)
	if err != nil || snapshot.Status != "cancelled" || !snapshot.Terminal() || snapshot.InvestigationID != turn.ID {
		t.Fatalf("cancellation did not expose terminal state: %+v, %v", snapshot, err)
	}
	if _, _, err := database.ClaimNextAgentExecution(context.Background(), time.Minute); !errors.Is(err, storage.ErrAgentExecutionUnavailable) {
		t.Fatalf("a worker claimed a terminal cancellation: %v", err)
	}
	if _, err = database.CancelInvestigation(context.Background(), principal, organization,
		turn.ID); !errors.Is(err, investigation.ErrAlreadyEnded) {
		t.Fatalf("cancelling a terminal investigation = %v, want an explicit refusal", err)
	}
	events, err := database.AuditEvents(context.Background(), principal, organization, audit.Page{})
	if err != nil {
		t.Fatalf("reading the audit trail: %v", err)
	}
	for _, event := range events.Events {
		if event.Action == audit.ActionInvestigationCancelled {
			if event.Actor != principal.Actor() || event.Target.Kind != audit.TargetInvestigation ||
				event.Target.ID != turn.ID.String() {
				t.Fatalf("cancellation audit attribution = actor %+v target %+v", event.Actor, event.Target)
			}
			return
		}
	}
	t.Fatal("cancelling an investigation produced no atomic audit event")
}

func TestManualInvestigationCreationAuditUsesPrincipalAndInvestigationTarget(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	principal := ownerOf(t, organization)
	opened, err := database.CreateInvestigation(context.Background(), principal, organization,
		investigation.NewInvestigation{
			Subject: "manual", WindowFrom: time.Now().Add(-time.Hour), WindowUntil: time.Now(),
		}, 1)
	if err != nil {
		t.Fatal(err)
	}
	events, err := database.AuditEvents(context.Background(), principal, organization, audit.Page{})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events.Events {
		if event.Action == audit.ActionInvestigationOpened {
			if event.Actor != principal.Actor() || event.Target.Kind != audit.TargetInvestigation ||
				event.Target.ID != opened.ID.String() {
				t.Fatalf("creation audit attribution = actor %+v target %+v", event.Actor, event.Target)
			}
			return
		}
	}
	t.Fatal("creating an Investigation produced no atomic audit event")
}

func TestRetainedInvestigationCancellationStopsPendingAndExecutingRelayJobs(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	registration := enrolledRelay(t, database, organization)
	integration := kubernetesIntegration(t, database, organization, registration)
	pool, err := poolForTest(database, organization)
	if err != nil {
		t.Fatal(err)
	}
	investigationID := uuid.New()
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO investigation (org_id, investigation_id, subject, window_from, window_until, status)
		VALUES ($1, $2, 'cancel retained cluster work', now() - interval '1 hour', now(), $3)`,
		organization, investigationID, int16(investigation.StatusRunning)); err != nil {
		t.Fatalf("seeding an Investigation without an execution: %v", err)
	}
	retained, err := database.Investigation(t.Context(), organization, investigationID)
	if err != nil || retained.ExecutionID != uuid.Nil || retained.Status != investigation.StatusRunning {
		t.Fatalf("retained Investigation must be running without an execution: %+v, %v", retained, err)
	}
	newJob := func() uuid.UUID {
		t.Helper()
		id := uuid.New()
		if _, err := pool.Exec(t.Context(), `
			INSERT INTO relay_job (org_id, job_id, investigation_id, integration_id, registration_id,
			                      capability_id, capability_version, arguments)
			VALUES ($1, $2, $3, $4, $5, 'kubernetes.workload.runtime', 1, $6)`,
			organization, id, investigationID, integration, registration, []byte("bounded")); err != nil {
			t.Fatalf("seeding retained Investigation-owned Relay work: %v", err)
		}
		return id
	}
	running := newJob()
	session := uuid.New()
	claim(t, database, organization, registration, session)
	pending := newJob()

	if _, err = database.CancelInvestigation(context.Background(), ownerOf(t, organization),
		organization, investigationID); err != nil {
		t.Fatalf("cancelling investigation-owned Relay work: %v", err)
	}
	for _, scenario := range []struct {
		name string
		id   uuid.UUID
		want storage.JobStatus
	}{
		{name: "executing", id: running, want: storage.JobLeased},
		{name: "pending", id: pending, want: storage.JobCancelled},
	} {
		var status storage.JobStatus
		var requested bool
		if err := pool.QueryRow(context.Background(), `
			SELECT status, cancel_requested_at IS NOT NULL
			  FROM relay_job WHERE org_id = $1 AND job_id = $2`,
			organization, scenario.id).Scan(&status, &requested); err != nil {
			t.Fatalf("reading %s Relay work: %v", scenario.name, err)
		}
		if status != scenario.want || !requested {
			t.Errorf("%s Relay work status=%d cancellation_requested=%v, want status=%d and a durable stop",
				scenario.name, status, requested, scenario.want)
		}
	}
	cancellations, err := database.PendingCancellations(context.Background(), organization, session)
	if err != nil || len(cancellations) != 1 || cancellations[0].JobID != running {
		t.Fatalf("the real Relay session cannot observe its durable cancellation: %+v, %v",
			cancellations, err)
	}
}

func TestInvestigationCancellationCannotRacePastAConcurrentRelayJob(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"cancel investigation", "disconnect integration"} {
		t.Run(operation, func(t *testing.T) {

			database, organization := migratedDatabase(t)
			registration := enrolledRelay(t, database, organization)
			integration := kubernetesIntegration(t, database, organization, registration)
			conversation := openConversation(t, database, organization, "cancel concurrent cluster work")
			say(t, database, organization, conversation.ID, "stop the concurrent read")
			turn, opened, err := openTurnForTest(database, context.Background(), organization, conversation.ID,
				turnWindowLead)
			if err != nil || !opened {
				t.Fatalf("opening the investigation: opened=%v error=%v", opened, err)
			}
			pool, err := poolForTest(database, organization)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = pool.Exec(context.Background(), `
		CREATE FUNCTION hold_investigation_job() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(82734019); RETURN NEW; END $$;
		CREATE TRIGGER hold_investigation_job BEFORE INSERT ON relay_job
		FOR EACH ROW EXECUTE FUNCTION hold_investigation_job()`); err != nil {
				t.Fatalf("installing the deterministic concurrent-insert barrier: %v", err)
			}
			barrier, err := pool.Acquire(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer barrier.Release()
			if _, err = barrier.Exec(context.Background(), `SELECT pg_advisory_lock(82734019)`); err != nil {
				t.Fatalf("holding the concurrent-insert barrier: %v", err)
			}
			unlocked := false
			defer func() {
				if !unlocked {
					_, _ = barrier.Exec(context.Background(), `SELECT pg_advisory_unlock(82734019)`)
				}
			}()
			execution, err := database.ClaimAgentExecution(t.Context(), organization, turn.ExecutionID, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			job := storage.RelayJob{
				ID:                uuid.New(),
				ToolRunID:         beginRelayToolRun(t, database, organization, execution, integration),
				IntegrationID:     integration,
				RegistrationID:    registration,
				CapabilityID:      "kubernetes.workload.runtime",
				CapabilityVersion: 1,
				Arguments:         []byte("bounded"),
			}
			var secondRun uuid.UUID
			if operation == "disconnect integration" {
				secondRun = beginRelayToolRun(t, database, organization, execution, integration)
			}
			enqueued := make(chan error, 1)
			go func() {
				enqueueError := database.EnqueueAgentToolJob(context.Background(), organization, execution.ID, execution.LeaseToken, job)
				enqueued <- enqueueError
			}()
			deadline := time.After(10 * time.Second)
			for {
				var waiting bool
				err = pool.QueryRow(context.Background(), `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			                WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'
			                  AND query LIKE '%INSERT INTO relay_job%')`).Scan(&waiting)
				if err != nil {
					t.Fatalf("observing the blocked concurrent insert: %v", err)
				}
				if waiting {
					break
				}
				select {
				case <-deadline:
					t.Fatal("the concurrent Relay insert never reached its deterministic barrier")
				case <-time.After(10 * time.Millisecond):
				}
			}
			principal := ownerOf(t, organization)
			cancelled := make(chan error, 1)
			go func() {
				if operation == "disconnect integration" {
					cancelled <- database.DisconnectIntegration(context.Background(), principal, organization, integration)
				} else {
					_, cancelError := database.CancelInvestigation(context.Background(), principal, organization, turn.ID)
					cancelled <- cancelError
				}
			}()
			cancelCompleted := false
			select {
			case err = <-cancelled:
				cancelCompleted = true
				t.Errorf("cancellation raced past an execution-owned insert: %v", err)
			case <-time.After(150 * time.Millisecond):
			}
			if _, err = barrier.Exec(context.Background(), `SELECT pg_advisory_unlock(82734019)`); err != nil {
				t.Fatalf("releasing the concurrent-insert barrier: %v", err)
			}
			unlocked = true
			if err = <-enqueued; err != nil {
				t.Fatalf("enqueueing the synchronized Relay job: %v", err)
			}
			if !cancelCompleted {
				err = <-cancelled
				if err != nil {
					t.Fatalf("cancelling synchronized Relay work: %v", err)
				}
			}
			var status storage.JobStatus
			if err = pool.QueryRow(context.Background(),
				`SELECT status FROM relay_job WHERE org_id = $1 AND job_id = $2`,
				organization, job.ID).Scan(&status); err != nil {
				t.Fatalf("reading synchronized Relay work: %v", err)
			}
			if status != storage.JobCancelled {
				t.Fatalf("concurrent Relay work survived cancellation with status %d", status)
			}
			if operation == "disconnect integration" {
				job.ID = uuid.New()
				job.ToolRunID = secondRun
				if err := database.EnqueueAgentToolJob(context.Background(), organization, execution.ID, execution.LeaseToken, job); !errors.Is(err, storage.ErrJobRefused) {
					t.Fatalf("disconnected job admitted: %v", err)
				}
				otherJob := enqueue(t, database, organization, registration)
				jobs := claim(t, database, organization, registration, uuid.New())
				if len(jobs) != 1 || jobs[0].ID != otherJob {
					t.Fatalf("Disconnect affected another integration or claimed retired work: %+v", jobs)
				}
			}
		})
	}
}
