package controlplane

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type multiReadModel struct {
	concludingModel
	rounds int
}

func (m *multiReadModel) Chat(ctx context.Context, prompt []*message.Msg, opts ...model.CallOption) (*model.ChatResponse, error) {
	if reportRequested(opts) {
		return m.concludingModel.Chat(ctx, prompt, opts...)
	}
	m.rounds++
	if m.rounds > 21 || m.rounds == 21 && len(prompt) > 0 && prompt[len(prompt)-1].Name == "system" {
		return investigationRecap(), nil
	}
	const input = `{"purpose":"Compare evidence","input":{"limit":1}}`
	response := toolResponse(fmt.Sprintf("read-%d", m.rounds), "slack_list_channels", input)
	if m.rounds == 1 {
		response.Content = append(response.Content, toolResponse("parallel-read", "slack_list_channels", input).Content...)
	}
	return response, nil
}

func TestChatIterationLimitPreservesFinalAnswer(t *testing.T) {
	plane, vendor := agentPlane(t, &multiReadModel{})
	vendor.channels = `{"ok":true,"channels":[{"id":"C0OPS","name":"operations"}]}`
	if status, body := plane.createSlack(t, "Operations", "xoxb-good-token-1234"); status != http.StatusCreated {
		t.Fatalf("create Slack = %d: %s", status, body)
	}
	base := plane.base(surfaceOrg) + "/conversations"
	_, body := plane.call(t, http.MethodPost, base, map[string]string{"title": "Summary"})
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	_, body = plane.call(t, http.MethodPost, base+"/"+chat.ID+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "What happened?"})
	var accepted struct{ EventsURL string }
	decodeInto(t, body, &accepted)
	stream := openSnapshotStream(t, plane, accepted.EventsURL)
	defer func() { _ = stream.Body.Close() }()
	events, err := io.ReadAll(stream.Body)
	if err != nil {
		t.Fatal(err)
	}
	snapshots := assertSerializedSnapshots(t, string(events))
	terminal := snapshots[len(snapshots)-1]
	answer, _ := terminal["message"].(map[string]any)
	text, _ := answer["text"].(string)
	if terminal["status"] != "completed" || terminal["reason"] != "iteration_limit" || !strings.Contains(text, "Iteration limit") || !strings.Contains(text, "No cause established.") {
		t.Fatalf("limited reply: status=%v reason=%v reply=%q", terminal["status"], terminal["reason"], text)
	}
}

func TestInvestigationFinishesAfterThirtyMinutesAndTwentyRounds(t *testing.T) {
	model := &multiReadModel{}
	plane, vendor := agentPlane(t, model)
	vendor.channels = `{"ok":true,"channels":[{"id":"C0OPS","name":"operations"}]}`
	if status, body := plane.createSlack(t, "Operations", "xoxb-good-token-1234"); status != http.StatusCreated {
		t.Fatalf("create Slack = %d: %s", status, body)
	}
	ageInvestigationClaim(t, plane, 35*60)
	_, id := plane.openConversation(t, "Long investigation", "Compare all evidence")
	body := plane.awaitInvestigation(t, id)
	var detail struct {
		Status   string
		ToolRuns []struct{ Outcome string } `json:"runs"`
	}
	decodeInto(t, body, &detail)
	if detail.Status != "concluded" || len(detail.ToolRuns) != 22 {
		t.Fatalf("got %s with %d Tool Runs: %.320s", detail.Status, len(detail.ToolRuns), body)
	}
	for _, run := range detail.ToolRuns {
		if run.Outcome != "succeeded" {
			t.Fatalf("Tool outcome %s", run.Outcome)
		}
	}
}

type cutoffModel struct{ eventContractModel }

func (m *cutoffModel) Chat(ctx context.Context, prompt []*message.Msg, opts ...model.CallOption) (*model.ChatResponse, error) {
	if m.calls > 0 && !reportRequested(opts) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return m.eventContractModel.Chat(ctx, prompt, opts...)
}

func TestInvestigationUsesReportReserve(t *testing.T) {
	plane, vendor := agentPlane(t, &cutoffModel{eventContractModel{tool: "slack_list_channels"}})
	vendor.channels = `{"ok":true,"channels":[{"id":"C0INCIDENT","name":"incidents"}]}`
	if status, body := plane.createSlack(t, "Operations", "xoxb-good-token-1234"); status != http.StatusCreated {
		t.Fatal(body)
	}
	ageInvestigationClaim(t, plane, 55*60-3)
	_, id := plane.openConversation(t, "Investigation with a slow read", "Compare all evidence")
	body := plane.awaitInvestigation(t, id)
	var got struct {
		Status, ConclusionStatus string
		Findings, Limitations    []any
	}
	decodeInto(t, body, &got)
	if got.Status != "concluded" || got.ConclusionStatus != "inconclusive" || len(got.Findings) != 1 || len(got.Limitations) == 0 {
		t.Fatalf("expected an evidence-backed limited conclusion, got %.350s", body)
	}
}

func ageInvestigationClaim(t *testing.T, plane *integrationPlane, seconds int) {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	// Advance the elapsed clock at the first claim without aging the worker lease.
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE FUNCTION age_investigation() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 NEW.started_at = NEW.started_at - interval '%d seconds';
 RETURN NEW;
 END $$;
 CREATE TRIGGER age_investigation BEFORE UPDATE OF started_at ON agent_execution
 FOR EACH ROW WHEN (NEW.investigation_id IS NOT NULL AND OLD.started_at IS NULL)
 EXECUTE FUNCTION age_investigation()`, seconds))
	if err != nil {
		t.Fatal(err)
	}
}
