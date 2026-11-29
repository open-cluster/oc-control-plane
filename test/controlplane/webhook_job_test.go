package controlplane

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	relayv1 "github.com/open-cluster/oc-relay/gen/go/opencluster/relay/v1"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/kubernetes"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/relay/capability"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestTerminalSlackMessageRecoveryIsUnavailableWithoutAgent(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-terminal-no-agent")
	plane := startSlackPlaneWithOptions(t, vendor, app.Options{})
	status, body := plane.createSlack(t, "Terminal Slack source", "xoxb-terminal-no-agent")
	if status != http.StatusCreated {
		t.Fatalf("creating Slack Integration = %d: %s", status, body)
	}
	var created createdBody
	decodeInto(t, body, &created)

	database, err := pgx.Connect(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	conversationID := recordTerminalSlackMessageWork(t, database, created.Integration.ID,
		"terminal-without-agent", []byte(`{"event_id":"terminal-without-agent"}`), 8)

	type recoveryState struct {
		Status         int
		Attempts       int
		LeaseOwner     string
		LeaseEpoch     int64
		LeaseExpiresAt *time.Time
		AvailableAt    time.Time
		FailureClass   string
		FailureMessage string
		UpdatedAt      time.Time
		SuccessAudits  int
	}
	readState := func() recoveryState {
		t.Helper()
		var state recoveryState
		err := database.QueryRow(context.Background(), `SELECT status, attempts, lease_owner,
			lease_epoch, lease_expires_at, available_at, failure_class, failure_message, updated_at,
			(SELECT count(*) FROM audit_event
			  WHERE org_id = work.org_id AND action = 'slack-message.recovered')
			FROM slack_message_work work
			WHERE org_id = $1 AND conversation_id = $2 AND message_sequence = 1`,
			surfaceOrg, conversationID).Scan(&state.Status, &state.Attempts, &state.LeaseOwner,
			&state.LeaseEpoch, &state.LeaseExpiresAt, &state.AvailableAt, &state.FailureClass,
			&state.FailureMessage, &state.UpdatedAt, &state.SuccessAudits)
		if err != nil {
			t.Fatal(err)
		}
		return state
	}
	before := readState()

	status, body = plane.call(t, http.MethodPost,
		plane.base(surfaceOrg)+"/slack/conversations/"+conversationID+"/messages/1/recover", nil)
	if status != http.StatusServiceUnavailable ||
		!strings.Contains(body, "no model provider configured") {
		t.Fatalf("recovering Slack Message without an Agent = %d: %s", status, body)
	}
	after := readState()
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("refused Slack recovery changed work state: before=%+v after=%+v", before, after)
	}
}

func TestTerminalSlackMessageCanBeRecoveredByConversationAndMessage(t *testing.T) {
	plane := startSlackPlane(t, newVendorFake(t, "xoxb-terminal-work"))
	status, body := plane.createSlack(t, "Terminal webhook source", "xoxb-terminal-work")
	if status != http.StatusCreated {
		t.Fatalf("creating Slack = %d: %s", status, body)
	}
	var created createdBody
	decodeInto(t, body, &created)

	ctx := context.Background()
	database, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(ctx) }()
	conversationID := recordTerminalSlackMessageWork(t, database, created.Integration.ID,
		"terminal-group", []byte(`{"event_id":"terminal-slack-first"}`), 8)
	base := plane.base(surfaceOrg) + "/slack/conversations/" + conversationID + "/messages/1/recover"
	ensureTestOrganization(t, plane.dsn, neighbourOrg)
	if _, err := database.Exec(ctx, `UPDATE organization_membership SET org_id = $2 WHERE org_id = $1`,
		surfaceOrg, neighbourOrg); err != nil {
		t.Fatal(err)
	}
	other := plane.base(neighbourOrg) + "/slack/conversations/" + conversationID + "/messages/1/recover"
	if status, body = plane.call(t, http.MethodPost, other, nil); status != http.StatusConflict {
		t.Fatalf("recovering another organization's work = %d: %s", status, body)
	}
	if _, err := database.Exec(ctx, `UPDATE organization_membership SET org_id = $2 WHERE org_id = $1`,
		neighbourOrg, surfaceOrg); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `
		CREATE FUNCTION refuse_slack_recovery_audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.action = 'slack-message.recovered' THEN
				RAISE EXCEPTION 'recovery audit refused';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER refuse_slack_recovery_audit
		BEFORE INSERT ON audit_event FOR EACH ROW EXECUTE FUNCTION refuse_slack_recovery_audit()`); err != nil {
		t.Fatal(err)
	}
	if status, body = plane.call(t, http.MethodPost, base, nil); status != http.StatusInternalServerError {
		t.Fatalf("recovery with refused audit = %d: %s", status, body)
	}
	var workStatus, attempts int
	if err := database.QueryRow(ctx, `SELECT status, attempts FROM slack_message_work
		WHERE org_id = $1 AND conversation_id = $2 AND message_sequence = 1`,
		surfaceOrg, conversationID).Scan(&workStatus, &attempts); err != nil || workStatus != 4 || attempts != 8 {
		t.Fatalf("failed audit changed work status=%d attempts=%d error=%v", workStatus, attempts, err)
	}
	if _, err := database.Exec(ctx, `
		DROP TRIGGER refuse_slack_recovery_audit ON audit_event;
		DROP FUNCTION refuse_slack_recovery_audit()`); err != nil {
		t.Fatal(err)
	}
	if status, body = plane.call(t, http.MethodPost, base, nil); status != http.StatusNoContent {
		t.Fatalf("recovering terminal work = %d: %s", status, body)
	}
	var auditedIntegration string
	var auditedSequence int
	if err = database.QueryRow(ctx, `
		SELECT detail->>'integrationId', (detail->>'messageSequence')::integer
		  FROM audit_event
		 WHERE org_id = $1 AND action = 'slack-message.recovered' AND target_id = $2`,
		surfaceOrg, conversationID).Scan(&auditedIntegration, &auditedSequence); err != nil ||
		auditedIntegration != created.Integration.ID || auditedSequence != 1 {
		t.Fatalf("recovery audit omitted message context: integration=%q sequence=%d error=%v",
			auditedIntegration, auditedSequence, err)
	}
	var executionCount int
	if err := database.QueryRow(ctx, `SELECT count(*) FROM agent_execution
		WHERE org_id = $1 AND conversation_id = $2 AND message_sequence = 1`,
		surfaceOrg, conversationID).Scan(&executionCount); err != nil || executionCount != 1 {
		t.Fatalf("recovery admitted %d Chat executions: %v", executionCount, err)
	}
	if status, body = plane.call(t, http.MethodPost, base, nil); status != http.StatusConflict {
		t.Fatalf("recovering nonterminal work = %d: %s", status, body)
	}
}

func recordTerminalSlackMessageWork(t *testing.T, database *pgx.Conn, integration, identity string, body []byte, attempts int) string {
	t.Helper()
	ctx := context.Background()
	digest := sha256.Sum256(body)
	var conversationID string
	if err := database.QueryRow(ctx, `WITH delivery AS (
		INSERT INTO webhook_delivery (delivery_id, org_id, integration_id, content_digest, provider_identity)
		VALUES ($4, $1, $2, $3, $8) RETURNING delivery_id, org_id, integration_id
	), chat AS (
		INSERT INTO conversation (conversation_id, org_id, source, title)
		SELECT $6, org_id, 'slack', 'Slack replay' FROM delivery RETURNING conversation_id, org_id
	), installation AS (
		INSERT INTO integration_installation (org_id, integration_id, provider, installation_key)
		SELECT org_id, integration_id, 'slack', ARRAY['A0OPENCLUSTER', $8] FROM delivery
	), binding AS (
		INSERT INTO slack_conversation (conversation_id, org_id, integration_id, channel_id, thread_ts)
		SELECT conversation_id, org_id, integration_id, 'CLEGACY', '1.0' FROM chat JOIN delivery USING (org_id)
	), message AS (
		INSERT INTO conversation_message
			(conversation_id, org_id, sequence, role, author_id, text, provider_message_id, window_from, window_until)
		SELECT conversation_id, org_id, 1, 1, 'UREPLAY', 'investigate', '1.0', now()-interval '1 hour', now()
		FROM chat RETURNING conversation_id, org_id, sequence
	)
		INSERT INTO slack_message_work
			(work_id, org_id, delivery_id, integration_id, conversation_id, message_sequence,
			 status, attempts, failure_class, failure_message, updated_at)
		SELECT $5, delivery.org_id, delivery.delivery_id, delivery.integration_id,
		       message.conversation_id, message.sequence, 4, $7, 'provider-work-failed', 'safe failure', now()
		FROM delivery JOIN message USING (org_id)
		RETURNING conversation_id`, surfaceOrg, integration, digest[:], uuid.New(), uuid.New(), uuid.New(), attempts, identity).
		Scan(&conversationID); err != nil {
		t.Fatalf("recording terminal Slack Message work: %v", err)
	}
	return conversationID
}

func TestSlackMessageRecoveryIsRefusedToEditorsAndViewers(t *testing.T) {
	plane := startIdentityPlane(t)
	admin := bootstrapIdentityAdmin(t, plane, "admin@example.test", "Admin",
		"initial administrator password")
	base := plane.base(identityOrg) + "/slack/conversations/" + uuid.NewString() + "/messages/1/recover"
	for _, role := range []string{"editor", "viewer"} {
		email := role + "@example.test"
		password := "a sufficiently long " + role + " password"
		member := plane.call(t, http.MethodPost,
			"http://"+plane.api+"/api/v1/local-users", map[string]any{
				"email": email, "displayName": role, "role": role, "password": password,
			}, asSession(admin))
		if member.status != http.StatusCreated {
			t.Fatalf("creating %s = %d: %s", role, member.status, member.body)
		}
		signedIn := plane.call(t, http.MethodPost, "http://"+plane.api+"/api/v1/auth/local/sign-in",
			map[string]any{"email": email, "password": password})
		if signedIn.status != http.StatusOK {
			t.Fatalf("signing in %s = %d: %s", role, signedIn.status, signedIn.body)
		}
		credential := asSession(sessionCookie(t, signedIn))
		if recovered := plane.call(t, http.MethodPost, base, nil, credential); recovered.status != http.StatusForbidden {
			t.Fatalf("%s recovery = %d: %s", role, recovered.status, recovered.body)
		}
	}
}

func TestKubernetesWorkloadToolRunsAcrossTheComposedRelayAndDatabase(t *testing.T) {
	plane := startIntegrationPlane(t)
	connection := dialRelay(t, plane.relayAt)
	stream := connectSession(t, connection, surfaceOrg, plane.relay)
	awaitSessionAccepted(t, stream)

	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/integrations",
		map[string]any{
			"type": "kubernetes", "name": "Production Cluster",
			"relayId":       plane.relay.registration.String(),
			"configuration": map[string]any{"namespaceAllowList": "shop"},
		})
	if status != http.StatusCreated {
		t.Fatalf("creating the kubernetes integration = %d: %s", status, body)
	}
	var created createdBody
	decodeInto(t, body, &created)
	if status, body = plane.call(t, http.MethodPost,
		plane.base(surfaceOrg)+"/integrations/"+created.Integration.ID+"/verify", nil); status != http.StatusOK {
		t.Fatalf("verifying the Relay's advertised reads = %d: %s", status, body)
	}
	database, err := storage.OpenDatabase(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	organization, err := uuid.Parse(surfaceOrg)
	if err != nil {
		t.Fatal(err)
	}
	integration, err := database.Integration(context.Background(), organization,
		uuid.MustParse(created.Integration.ID))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	tool := kubernetes.Definition(kubernetes.RelayExecutor{Database: database}).Tools[0]
	principal := ownerOf(t, organization)
	chatRead := func() (storage.AgentExecution, integrations.ToolRequest) {
		t.Helper()
		chat, createErr := database.OpenConversation(ctx, principal, organization, conversation.NewConversation{
			Source: conversation.SourceWeb, Title: "checkout",
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		accepted, admitErr := database.AdmitAgentChat(ctx, principal, organization, chat.ID, uuid.New(),
			conversation.NewMessage{Text: "Read the checkout workload."})
		if admitErr != nil {
			t.Fatal(admitErr)
		}
		claim, claimErr := database.ClaimAgentExecution(ctx, organization, accepted.ID, time.Minute)
		if claimErr != nil {
			t.Fatal(claimErr)
		}
		request := integrations.ToolRequest{
			Integration: integration,
			Arguments: map[string]any{
				"namespace": "shop", "workloadKind": "Deployment", "workloadName": "checkout",
				"maxPods": float64(3),
			},
			WindowFrom: time.Now().Add(-time.Hour), WindowUntil: time.Now(),
			ExecutionID: claim.ID, ExecutionLeaseToken: claim.LeaseToken,
		}
		request.ToolRunID, admitErr = database.BeginAgentToolRun(ctx, organization, claim, investigation.ToolRun{
			IntegrationID: integration.ID, Tool: tool.Name, Arguments: request.Arguments,
			WindowFrom: request.WindowFrom, WindowUntil: request.WindowUntil, StartedAt: time.Now(),
		}, nil)
		if admitErr != nil {
			t.Fatal(admitErr)
		}
		return claim, request
	}
	type answer struct {
		result integrations.ToolResult
		err    error
	}
	claim, request := chatRead()
	completed := make(chan answer, 1)
	go func() {
		result, callErr := tool.Run(ctx, request)
		completed <- answer{result: result, err: callErr}
	}()
	select {
	case failed := <-completed:
		t.Fatalf("the Relay-backed Tool failed before dispatch: %v (status=%s grants=%v note=%q verified=%s relay=%s)",
			failed.err, integration.Status.String(), integration.VerificationGrants,
			"", integration.VerifiedAt, integration.RelayID)
	case <-time.After(500 * time.Millisecond):
	}
	assignment := awaitAssignment(t, stream)
	arguments := assignment.GetArguments().GetKubernetesWorkloadRuntimeV1()
	if arguments == nil || arguments.GetNamespace() != "shop" ||
		arguments.GetWorkloadName() != "checkout" || arguments.GetMaxPods() != 3 {
		t.Fatalf("relay assignment arguments = %+v", arguments)
	}
	sendResult(t, stream, assignment.GetJobId(), assignment.GetLeaseEpoch()-1)
	if refused := awaitResultAck(t, stream); refused.GetDisposition() !=
		relayv1.ResultAck_DISPOSITION_STALE_STOP_RESENDING {
		t.Fatalf("a stale Relay result crossed the Tool's lease fence: %v", refused.GetDisposition())
	}
	select {
	case finished := <-completed:
		t.Fatalf("a stale Relay result finished the Tool: %+v error=%v", finished.result, finished.err)
	default:
	}
	if err = stream.Send(&relayv1.RelayToControl{Message: &relayv1.RelayToControl_JobResult{
		JobResult: &relayv1.JobResult{
			JobId: assignment.GetJobId(), LeaseEpoch: assignment.GetLeaseEpoch(),
			Outcome: &relayv1.JobResult_Result{Result: &relayv1.CapabilityResult{
				Result: &relayv1.CapabilityResult_KubernetesWorkloadRuntimeV1{
					KubernetesWorkloadRuntimeV1: &relayv1.KubernetesWorkloadRuntimeResultV1{
						Outcome:          relayv1.KubernetesReadOutcome_KUBERNETES_READ_OUTCOME_SUCCESS,
						Pods:             []*relayv1.KubernetesPodRuntime{{Name: "checkout-1", Phase: "Running"}},
						ReturnedPodCount: 1, AppliedMaxPods: 3, Complete: true,
					},
				},
			}},
		},
	}}); err != nil {
		t.Fatalf("sending the real Relay result: %v", err)
	}
	awaitResultAck(t, stream)
	select {
	case got := <-completed:
		if got.err != nil {
			t.Fatalf("executing the Relay-backed Tool: %v", got.err)
		}
		if len(got.result.Sources) != 1 || got.result.Sources[0] != "shop/deployment/checkout" {
			t.Fatalf("result provenance = %+v", got.result.Sources)
		}
		if err := database.CompleteAgentToolRun(ctx, organization, claim, investigation.ToolRun{
			ID: request.ToolRunID, Summary: got.result.Summary, Sources: got.result.Sources,
			Outcome: investigation.RunSucceeded, FinishedAt: time.Now(),
		}, nil); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatalf("the Relay-backed Tool did not finish: %v", ctx.Err())
	}
	pool, err := pgx.Connect(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pool.Close(context.Background()) }()
	var owned bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM relay_job j JOIN investigation_tool_run r USING (org_id, tool_run_id)
			WHERE j.org_id = $1 AND j.job_id = $2 AND j.investigation_id IS NULL
			  AND r.execution_id = $3 AND r.investigation_id IS NULL AND r.outcome = 1)`,
		organization, assignment.GetJobId(), claim.ID).Scan(&owned); err != nil || !owned {
		t.Fatalf("the completed Relay read did not belong to Chat: %t, %v", owned, err)
	}
	cancelledClaim, cancelledRequest := chatRead()
	cancelledContext, cancelRead := context.WithCancel(ctx)
	defer cancelRead()
	cancelled := make(chan answer, 1)
	go func() {
		result, readErr := tool.Run(cancelledContext, cancelledRequest)
		cancelled <- answer{result: result, err: readErr}
	}()
	select {
	case failed := <-cancelled:
		t.Fatalf("the cancellable Tool failed before dispatch: %v", failed.err)
	case <-time.After(500 * time.Millisecond):
	}
	cancellable := awaitAssignment(t, stream)
	if _, err := pool.Exec(ctx, `DELETE FROM investigation_tool_run
		WHERE org_id = $1 AND tool_run_id = $2`, organization, cancelledRequest.ToolRunID); err == nil {
		t.Fatal("deleting a Tool Run discarded its leased Relay Job")
	}
	_, otherRequest := chatRead()
	otherContext, cancelOther := context.WithCancel(ctx)
	defer cancelOther()
	other := make(chan error, 1)
	go func() {
		_, err := tool.Run(otherContext, otherRequest)
		other <- err
	}()
	otherAssignment := awaitAssignment(t, stream)
	if _, err := database.CancelChatExecution(ctx, principal, organization, cancelledClaim.ConversationID, cancelledClaim.ID); err != nil {
		t.Fatal(err)
	}
	cancellation := awaitCancellation(t, stream)
	if cancellation.GetJobId() != cancellable.GetJobId() ||
		cancellation.GetLeaseEpoch() != cancellable.GetLeaseEpoch() {
		t.Fatalf("Tool cancellation addressed another durable execution: %+v", cancellation)
	}
	var jobStatus int16
	var requested bool
	if err = pool.QueryRow(context.Background(), `
		SELECT status, cancel_requested_at IS NOT NULL
		  FROM relay_job WHERE org_id = $1 AND job_id = $2`,
		organization.String(), cancellable.GetJobId()).Scan(&jobStatus, &requested); err != nil || jobStatus != int16(storage.JobLeased) || !requested {
		t.Fatalf("cancellation lost its durable leased Job: status=%d requested=%t error=%v",
			jobStatus, requested, err)
	}
	sendCancelledResult(t, stream, cancellable.GetJobId(), cancellable.GetLeaseEpoch())
	if acknowledged := awaitResultAck(t, stream); acknowledged.GetDisposition() !=
		relayv1.ResultAck_DISPOSITION_RECORDED {
		t.Fatalf("the cancelled Relay outcome was not durably recorded: %v", acknowledged.GetDisposition())
	}
	if err = pool.QueryRow(context.Background(), `
		SELECT status FROM relay_job WHERE org_id = $1 AND job_id = $2`,
		organization.String(), cancellable.GetJobId()).Scan(&jobStatus); err != nil || jobStatus != int16(storage.JobCancelled) {
		t.Fatalf("the cancelled Job did not retain its terminal outcome: status=%d error=%v", jobStatus, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status, cancel_requested_at IS NOT NULL
		FROM relay_job WHERE org_id = $1 AND job_id = $2`,
		organization, otherAssignment.GetJobId()).Scan(&jobStatus, &requested); err != nil || jobStatus != int16(storage.JobLeased) || requested {
		t.Fatalf("cancellation affected another Chat's leased job: status=%d requested=%t error=%v", jobStatus, requested, err)
	}
	cancelOther()
	awaitCancellation(t, stream)
	sendCancelledResult(t, stream, otherAssignment.GetJobId(), otherAssignment.GetLeaseEpoch())
	awaitResultAck(t, stream)
	select {
	case stopped := <-cancelled:
		if stopped.err == nil {
			t.Fatal("the cancelled Tool returned successful evidence")
		}
	case <-ctx.Done():
		t.Fatalf("the cancelled Tool did not return: %v", ctx.Err())
	}
	select {
	case err := <-other:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelling the Tool context returned %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("the second Tool did not return: %v", ctx.Err())
	}
	if _, err = pool.Exec(context.Background(), `
		UPDATE integration SET verification_grants = '{}'
		 WHERE org_id = $1 AND integration_id = $2`, organization.String(), integration.ID); err != nil {
		t.Fatalf("revoking the Integration's verified read: %v", err)
	}
	_, err = kubernetes.Definition(kubernetes.RelayExecutor{Database: database}).
		Tools[0].Run(ctx, integrations.ToolRequest{
		Integration: integration,
		Arguments: map[string]any{
			"namespace": "shop", "workloadKind": "Deployment", "workloadName": "checkout",
		},
	})
	if !errors.Is(err, storage.ErrJobRefused) {
		t.Fatalf("a stale Tool offer executed after its verified grant was revoked: %v", err)
	}
	var jobs int
	if err = pool.QueryRow(context.Background(), `
		SELECT count(*) FROM relay_job WHERE org_id = $1 AND integration_id = $2`,
		organization.String(), integration.ID).Scan(&jobs); err != nil || jobs != 3 {
		t.Fatalf("revoked verification wrote additional Relay jobs: count=%d error=%v", jobs, err)
	}
}

func TestKubernetesEventAndLogToolsRunAcrossTheComposedRelayAndDatabase(t *testing.T) {
	plane := startIntegrationPlane(t)
	connection := dialRelay(t, plane.relayAt)
	advertised := []string{capability.KubernetesWorkloadRuntime,
		capability.KubernetesNamespaceEvents, capability.KubernetesContainerLogs}
	registration := registerRelay(t, connection, plane.dsn, surfaceOrg, advertised...)
	stream := openStream(t, connection, surfaceOrg, registration)
	descriptors := make([]*relayv1.CapabilityDescriptor, 0, len(advertised))
	for _, name := range advertised {
		descriptors = append(descriptors, &relayv1.CapabilityDescriptor{
			CapabilityId: name, CapabilityVersion: capability.SchemaVersion1,
		})
	}
	if err := stream.Send(&relayv1.RelayToControl{Message: &relayv1.RelayToControl_Hello{
		Hello: &relayv1.Hello{ProtocolVersion: protocolVersionUnderTest,
			RelayVersion: "0.1.0-test", MaxConcurrentJobs: 4, Capabilities: descriptors},
	}}); err != nil {
		t.Fatalf("declaring the three Kubernetes reads: %v", err)
	}
	awaitSessionAccepted(t, stream)
	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/integrations",
		map[string]any{"type": "kubernetes", "name": "Observed Cluster",
			"relayId":       registration.registration.String(),
			"configuration": map[string]any{"namespaceAllowList": "shop"}})
	if status != http.StatusCreated {
		t.Fatalf("creating the Kubernetes Integration = %d: %s", status, body)
	}
	var created createdBody
	decodeInto(t, body, &created)
	if status, body = plane.call(t, http.MethodPost,
		plane.base(surfaceOrg)+"/integrations/"+created.Integration.ID+"/verify", nil); status != http.StatusOK {
		t.Fatalf("verifying the Relay's three reads = %d: %s", status, body)
	}
	database, err := storage.OpenDatabase(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	organization, err := uuid.Parse(surfaceOrg)
	if err != nil {
		t.Fatal(err)
	}
	integration, err := database.Integration(context.Background(), organization,
		uuid.MustParse(created.Integration.ID))
	if err != nil {
		t.Fatal(err)
	}
	until := time.Now().UTC().Truncate(time.Second)
	for _, testCase := range []struct {
		name      string
		index     int
		arguments map[string]any
		result    *relayv1.CapabilityResult
		source    string
	}{
		{name: "namespace events", index: 1,
			arguments: map[string]any{"namespace": "shop", "maxEvents": float64(5)},
			result: &relayv1.CapabilityResult{Result: &relayv1.CapabilityResult_KubernetesNamespaceEventsV1{
				KubernetesNamespaceEventsV1: &relayv1.KubernetesNamespaceEventsResultV1{
					Outcome: relayv1.KubernetesEventsOutcome_KUBERNETES_EVENTS_OUTCOME_SUCCESS,
					Events: []*relayv1.KubernetesEvent{{
						LastSeenAt: timestamppb.New(until.Add(-time.Minute)),
					}}, ReturnedEventCount: 1, AppliedMaxEvents: 5, Complete: true,
				},
			}}, source: "shop/events"},
		{name: "container logs", index: 2,
			arguments: map[string]any{"namespace": "shop", "podName": "checkout-1",
				"containerName": "api", "maxLines": float64(3), "maxBytes": float64(64)},
			result: &relayv1.CapabilityResult{Result: &relayv1.CapabilityResult_KubernetesContainerLogsV1{
				KubernetesContainerLogsV1: &relayv1.KubernetesContainerLogsResultV1{
					Outcome: relayv1.KubernetesLogsOutcome_KUBERNETES_LOGS_OUTCOME_SUCCESS,
					Lines: []*relayv1.KubernetesLogLine{{
						At: timestamppb.New(until.Add(-time.Minute)), Content: "ready",
					}}, ReturnedLineCount: 1, ReturnedByteCount: 5,
					AppliedMaxLines: 3, AppliedMaxBytes: 64, Complete: true,
				},
			}}, source: "shop/checkout-1/api"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			type completedRead struct {
				result integrations.ToolResult
				err    error
			}
			completed := make(chan completedRead, 1)
			go func() {
				result, readErr := kubernetes.Definition(kubernetes.RelayExecutor{Database: database}).
					Tools[testCase.index].Run(ctx, integrations.ToolRequest{
					Integration: integration, Arguments: testCase.arguments,
					WindowFrom: until.Add(-time.Hour), WindowUntil: until,
				})
				completed <- completedRead{result: result, err: readErr}
			}()
			select {
			case failed := <-completed:
				t.Fatalf("the authorized read failed before dispatch: %v", failed.err)
			case <-time.After(500 * time.Millisecond):
			}
			assignment := awaitAssignment(t, stream)
			if assignment.GetCapabilityId() != advertised[testCase.index] {
				t.Fatalf("assigned Relay read = %q, want %q", assignment.GetCapabilityId(),
					advertised[testCase.index])
			}
			if err := stream.Send(&relayv1.RelayToControl{Message: &relayv1.RelayToControl_JobResult{
				JobResult: &relayv1.JobResult{JobId: assignment.GetJobId(),
					LeaseEpoch: assignment.GetLeaseEpoch(),
					Outcome:    &relayv1.JobResult_Result{Result: testCase.result}},
			}}); err != nil {
				t.Fatalf("returning the typed Relay result: %v", err)
			}
			awaitResultAck(t, stream)
			select {
			case got := <-completed:
				if got.err != nil || len(got.result.Sources) != 1 ||
					got.result.Sources[0] != testCase.source {
					t.Fatalf("Relay Tool result = %+v, error = %v", got.result, got.err)
				}
			case <-ctx.Done():
				t.Fatalf("the Relay read did not finish: %v", ctx.Err())
			}
		})
	}
}
