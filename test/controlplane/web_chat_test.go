package controlplane

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
)

type chatReplyModel struct {
	bufferedModel
	text string
}

func (m chatReplyModel) Chat(context.Context, []*message.Msg, ...model.CallOption) (*model.ChatResponse, error) {
	return &model.ChatResponse{
		IsLast: true, StopReason: model.StopReasonStop,
		Content: []message.ContentBlock{message.TextBlock{Type: "text", Text: m.text}},
	}, nil
}

type openUIReplyModel struct {
	chatReplyModel
	evidence bool
}

func (m openUIReplyModel) Chat(ctx context.Context, messages []*message.Msg, opts ...model.CallOption) (*model.ChatResponse, error) {
	if m.evidence {
		for _, msg := range messages {
			for _, block := range msg.Content {
				if result, ok := block.(message.ToolResultBlock); ok && result.ID == "evidence" {
					var retained struct{ ToolRunID uuid.UUID }
					if err := json.Unmarshal([]byte(result.GetOutputText()), &retained); err != nil || retained.ToolRunID == uuid.Nil {
						return nil, errors.New("missing retained evidence")
					}
					m.text = strings.Replace(m.text, "TOOL_RUN", retained.ToolRunID.String(), 1)
					return m.chatReplyModel.Chat(ctx, messages, opts...)
				}
			}
		}
	}
	for _, msg := range messages {
		if text := msg.GetTextContent(""); text != nil && strings.Contains(*text, "root = Answer(") {
			if !strings.Contains(*text, "## Hoisting & Streaming") || strings.Contains(*text, "Never use references") {
				return nil, errors.New("Chat instructions do not match the OpenUI streaming grammar")
			}
			if m.evidence {
				return toolResponse("evidence", "slack_list_channels", `{"input":{}}`), nil
			}
			return m.chatReplyModel.Chat(ctx, messages, opts...)
		}
	}
	return chatReplyModel{text: "Plain reply"}.Chat(ctx, messages, opts...)
}

func TestOpenUIReplyNegotiatesLiveAndHistoricalReads(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		generated   bool
	}{
		{"generated", `root = Answer("Check the checkout service.", [{kind: "evidence", toolRunId: "TOOL_RUN"}])`, true},
		{"plain", "Plain provider response", false},
		{"empty", "  ", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := tc.reply
			rich := http.Header{"X-Opencluster-Presentation": {"openui-v1"}}
			modelReply := reply
			if !tc.generated {
				modelReply = "text/plain\n\n" + reply
			}
			plane, vendor := agentPlane(t, openUIReplyModel{chatReplyModel: chatReplyModel{text: modelReply}, evidence: tc.generated})
			if tc.generated {
				vendor.channels = `{"ok":true,"channels":[{"id":"C123","name":"checkout"}]}`
				if status, body := plane.createSlack(t, "Chat evidence", "xoxb-good-token-1234"); status != http.StatusCreated {
					t.Fatal(body)
				}
			}
			base := plane.base(surfaceOrg) + "/conversations"
			_, body := plane.call(t, http.MethodPost, base, map[string]string{"title": "Presentation"})
			var chat struct{ ID string }
			decodeInto(t, body, &chat)
			path := base + "/" + chat.ID + "/messages"
			input := map[string]string{"clientMessageId": uuid.NewString(), "text": "Summarize checkout"}
			code, body := plane.call(t, http.MethodPost, path, input, rich)
			if code != http.StatusAccepted {
				t.Fatal(body)
			}
			var accepted struct{ EventsURL, ExecutionID string }
			decodeInto(t, body, &accepted)
			for _, negotiated := range []bool{true, false} {
				events := accepted.EventsURL + "?format=delta"
				var headers http.Header
				if negotiated {
					events += "&presentation=openui-v1"
					headers = rich
				}
				stream := openSnapshotStream(t, plane, events)
				raw, err := io.ReadAll(stream.Body)
				_ = stream.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				if tc.name == "empty" {
					if !strings.Contains(string(raw), `"status":"failed"`) || !strings.Contains(string(raw), "model_error") {
						t.Fatalf("blank fallback did not fail: %s", raw)
					}
					continue
				}
				if tc.generated && negotiated {
					runPath := base + "/" + chat.ID + "/executions/" + accepted.ExecutionID + "/tool-runs"
					_, rows := plane.call(t, http.MethodGet, runPath, nil)
					var page struct{ Items []struct{ ToolRunID string } }
					decodeInto(t, rows, &page)
					if len(page.Items) != 1 || !strings.Contains(string(raw), page.Items[0].ToolRunID) {
						t.Fatalf("missing evidence reference: %s", raw)
					}
					evidencePath := plane.base(surfaceOrg) + "/tool-runs/" + page.Items[0].ToolRunID + "/observation?executionId="
					if status, data := plane.call(t, http.MethodGet, evidencePath+accepted.ExecutionID, nil); status != http.StatusOK || !strings.Contains(data, "checkout") {
						t.Fatalf("authorized evidence = %d: %s", status, data)
					}
					if status, _ := plane.call(t, http.MethodGet, evidencePath+uuid.NewString(), nil); status != http.StatusNotFound {
						t.Fatalf("different execution returned %d", status)
					}
					reply = strings.Replace(reply, "TOOL_RUN", page.Items[0].ToolRunID, 1)
					conn, err := pgx.Connect(t.Context(), plane.dsn)
					if err != nil {
						t.Fatal(err)
					}
					_, err = conn.Exec(t.Context(), `UPDATE organization_membership SET role='viewer' WHERE org_id=$1`, surfaceOrg)
					_ = conn.Close(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if status, response := plane.call(t, http.MethodGet, evidencePath+accepted.ExecutionID, nil); status != http.StatusForbidden || strings.Contains(response, "C123") {
						t.Fatalf("revoked evidence = %d: %s", status, response)
					}
				}
				for _, endpoint := range []string{path, base + "/" + chat.ID + "/executions/" + accepted.ExecutionID, "events"} {
					data := string(raw)
					if endpoint != "events" {
						code, data = plane.call(t, http.MethodGet, endpoint, nil, headers)
						if code != http.StatusOK {
							t.Fatal(data)
						}
					}
					switch {
					case !tc.generated:
						if !strings.Contains(data, reply) || strings.Contains(data, "updated OpenCluster client") {
							t.Fatalf("lost plain reply on %s: %s", endpoint, data)
						}
					case negotiated:
						encoded, err := json.Marshal(reply)
						if err != nil {
							t.Fatal(err)
						}
						if !strings.Contains(data, string(encoded)) || !strings.Contains(data, `"contentFormat":"openui-v1"`) {
							t.Fatalf("missing canonical reply on %s: %s", endpoint, data)
						}
					case strings.Contains(data, "root = Answer") || !strings.Contains(data, "updated OpenCluster client"):
						t.Fatalf("unexpected legacy reply on %s: %s", endpoint, data)
					}
				}
			}
			if tc.name == "plain" {
				status, replay := plane.call(t, http.MethodPost, path, input, rich)
				var repeated struct{ ExecutionID string }
				decodeInto(t, replay, &repeated)
				if status != http.StatusAccepted || repeated.ExecutionID != accepted.ExecutionID {
					t.Fatalf("retry of original OpenUI request = %d: %s", status, replay)
				}
				if status, _ := plane.call(t, http.MethodPost, path, input); status != http.StatusConflict {
					t.Fatalf("same message ID with changed format = %d", status)
				}
			}
		})
	}
}

func TestChatExecutionSnapshotUsesLongCommittedMessage(t *testing.T) {
	reply := strings.Repeat("界", 9000)
	plane, _ := agentPlane(t, chatReplyModel{text: reply})
	base := plane.base(surfaceOrg) + "/conversations"
	status, body := plane.call(t, http.MethodPost, base, map[string]string{"title": "Snapshot"})
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	if status != http.StatusCreated {
		t.Fatalf("create Chat = %d: %s", status, body)
	}
	messages := "/conversations/" + chat.ID + "/messages"
	status, body = plane.call(t, http.MethodPost, plane.base(surfaceOrg)+messages,
		map[string]string{"clientMessageId": uuid.NewString(), "text": "What happened?"})
	var accepted struct{ ExecutionID, EventsURL string }
	decodeInto(t, body, &accepted)
	path := base + "/" + chat.ID + "/executions/" + accepted.ExecutionID
	if status != http.StatusAccepted || accepted.EventsURL != strings.TrimPrefix(path, "http://"+plane.api)+"/events" {
		t.Fatalf("admission did not expose the execution stream: %d %s", status, body)
	}
	stream := openSnapshotStream(t, plane, accepted.EventsURL)
	defer func() { _ = stream.Body.Close() }()
	events, err := io.ReadAll(stream.Body)
	if err != nil {
		t.Fatal(err)
	}
	snapshots := assertSerializedSnapshots(t, string(events))
	terminal := snapshots[len(snapshots)-1]
	message, _ := terminal["message"].(map[string]any)
	if terminal["status"] != "completed" || message["text"] != reply {
		t.Fatalf("long Chat reply did not reach the terminal stream: status=%v", terminal["status"])
	}
	status, body = plane.call(t, http.MethodGet, path, nil)
	var snapshot struct {
		Status, DraftText string
		Message           struct {
			Sequence int64
			Text     string
		}
	}
	decodeInto(t, body, &snapshot)
	if status != http.StatusOK || snapshot.Status != "completed" || snapshot.DraftText != "" ||
		snapshot.Message.Sequence != 2 || snapshot.Message.Text != reply {
		t.Fatalf("snapshot did not use the committed Message: %d %s", status, body)
	}
	status, body = plane.call(t, http.MethodPost, path+"/cancel", nil)
	if status != http.StatusOK || strings.TrimSpace(body) != `{"status":"completed"}` {
		t.Fatalf("cancellation replaced a committed reply or returned more than its status: %d %s", status, body)
	}
	mismatched := base + "/" + uuid.NewString() + "/executions/" + accepted.ExecutionID
	if code, _ := plane.call(t, http.MethodGet, mismatched, nil); code != http.StatusNotFound {
		t.Fatalf("execution visible under an unrelated Conversation: %d", code)
	}
	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+messages, nil)
	var history struct {
		Items []struct{ ExecutionID, Text string }
	}
	decodeInto(t, body, &history)
	if status != http.StatusOK || len(history.Items) != 2 || history.Items[0].ExecutionID != accepted.ExecutionID || history.Items[1].ExecutionID != accepted.ExecutionID || history.Items[1].Text != reply {
		t.Fatalf("history did not link both Messages to their execution: %d", status)
	}
}

func TestChatAdmissionReplayOmitsRetainedInvestigationLink(t *testing.T) {
	plane, _ := agentPlane(t, concludingModel{})
	base := plane.base(surfaceOrg) + "/conversations"
	status, body := plane.call(t, http.MethodPost, base, map[string]string{"title": "Checkout"})
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	if status != http.StatusCreated {
		t.Fatalf("create Conversation = %d: %s", status, body)
	}

	path := base + "/" + chat.ID + "/messages"
	input := map[string]string{"clientMessageId": uuid.NewString(), "text": "What happened?"}
	status, body = plane.call(t, http.MethodPost, path, input)
	var accepted struct{ ExecutionID string }
	decodeInto(t, body, &accepted)
	if status != http.StatusAccepted || accepted.ExecutionID == "" {
		t.Fatalf("admit Chat = %d: %s", status, body)
	}

	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	legacy := uuid.New()
	inserted, err := conn.Exec(t.Context(), `
		WITH source AS (
		    INSERT INTO conversation (org_id, conversation_id, source, title)
		    VALUES ($1, gen_random_uuid(), 'slack', 'Private Slack thread') RETURNING conversation_id
		), retained AS (
		    INSERT INTO investigation (org_id, investigation_id, conversation_id, subject, window_from, window_until)
		    SELECT $1, $2, conversation_id, 'Retained Investigation', now()-interval '1 hour', now()
		    FROM source RETURNING investigation_id
		)
		UPDATE conversation_message SET investigation_id = retained.investigation_id
		FROM retained WHERE org_id = $1 AND conversation_id = $3 AND client_message_id = $4`,
		surfaceOrg, legacy, chat.ID, input["clientMessageId"])
	if err != nil || inserted.RowsAffected() != 1 {
		t.Fatalf("attach retained Investigation to one Message: %d rows, %v", inserted.RowsAffected(), err)
	}

	status, body = plane.call(t, http.MethodPost, path, input)
	var replay struct{ ExecutionID string }
	decodeInto(t, body, &replay)
	if status != http.StatusAccepted || replay != accepted || strings.Contains(body, legacy.String()) {
		t.Fatalf("Chat admission replay returned the wrong execution or a retained Investigation link: %d %s", status, body)
	}

	status, body = plane.call(t, http.MethodGet, path, nil)
	if status != http.StatusOK || strings.Contains(body, input["text"]) {
		t.Fatalf("history disclosed the Message from the private Investigation: %d %s", status, body)
	}
}

func TestExplicitInvestigationDoesNotOwnChatContext(t *testing.T) {
	plane, _ := agentPlane(t, concludingModel{})
	base := plane.base(surfaceOrg)
	status, body := plane.call(t, http.MethodPost, base+"/conversations", map[string]string{"title": "Checkout"})
	if status != http.StatusCreated {
		t.Fatalf("create Chat = %d: %s", status, body)
	}
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	headers := http.Header{"Idempotency-Key": {uuid.NewString()}}
	request := map[string]string{"conversationId": chat.ID, "question": "Find the cause of checkout latency"}
	var started struct{ ID, ExecutionID string }
	status, body = plane.call(t, http.MethodPost, base+"/investigations", request, headers)
	if status != http.StatusAccepted {
		t.Fatalf("start linked Investigation = %d: %s", status, body)
	}
	decodeInto(t, body, &started)
	var admission map[string]json.RawMessage
	decodeInto(t, body, &admission)
	if len(admission) != 5 || string(admission["conversationId"]) != `"`+chat.ID+`"` || admission["findings"] != nil {
		t.Fatalf("Investigation admission returned report data: %s", body)
	}
	status, body = plane.call(t, http.MethodPost, base+"/investigations", request, headers)
	var replay struct{ ID, ExecutionID string }
	decodeInto(t, body, &replay)
	if status != http.StatusAccepted || started.ID == "" || started.ExecutionID == "" || replay != started {
		t.Fatalf("linked Investigation retry = %d: %s", status, body)
	}
	request["question"] = "Different task"
	if status, body = plane.call(t, http.MethodPost, base+"/investigations", request, headers); status != http.StatusConflict {
		t.Fatalf("conflicting request = %d: %s", status, body)
	}
	if body := plane.awaitInvestigation(t, started.ID); !strings.Contains(body, `"status":"concluded"`) {
		t.Fatalf("linked Investigation did not conclude: %s", body)
	}
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	var session string
	err = conn.QueryRow(t.Context(), `SELECT session_id FROM agent_checkpoint
		WHERE org_id = $1 AND writer_execution_id = $2`, surfaceOrg, started.ExecutionID).Scan(&session)
	if err != nil || session != "execution/"+started.ExecutionID {
		t.Fatalf("linked Investigation checkpoint = %q: %v", session, err)
	}
	status, body = plane.call(t, http.MethodGet, base+"/conversations/"+chat.ID+"/messages", nil)
	if status != http.StatusOK || !strings.Contains(body, `"items":[]`) {
		t.Fatalf("Investigating added a Chat Message = %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodDelete, base+"/conversations/"+chat.ID, nil)
	if status != http.StatusNoContent {
		t.Fatalf("delete Chat = %d: %s", status, body)
	}
	for _, suffix := range []string{"", "/messages"} {
		if status, body := plane.call(t, http.MethodGet, base+"/conversations/"+chat.ID+suffix, nil); status != http.StatusNotFound {
			t.Fatalf("read deleted Chat at %q = %d: %s", suffix, status, body)
		}
	}
	if body := plane.awaitInvestigation(t, started.ID); !strings.Contains(body, `"status":"concluded"`) {
		t.Fatalf("Chat deletion changed a linked Investigation: %s", body)
	}
}

func TestWebChatRestoresContextAfterRestart(t *testing.T) {
	first, _ := agentPlane(t, concludingModel{})
	base := first.base(surfaceOrg) + "/conversations"
	status, body := first.call(t, http.MethodPost, base, map[string]string{"title": "Checkout"})
	if status != http.StatusCreated {
		t.Fatalf("create = %d: %s", status, body)
	}
	var opened struct{ ID string }
	decodeInto(t, body, &opened)
	path := "/conversations/" + opened.ID + "/messages"
	submit := func(plane *integrationPlane, text string) {
		t.Helper()
		status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path,
			map[string]string{"clientMessageId": uuid.NewString(), "text": text})
		if status != http.StatusAccepted {
			t.Fatalf("submit %q = %d: %s", text, status, body)
		}
	}
	submit(first, "Remember the amber deployment")
	awaitChatMessages(t, first, path, 2)
	first.shutdown()

	prompts := make(chan []*message.Msg, 2)
	address := freeAddress(t)
	restarted := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.DatabaseDSN = first.dsn
		cfg.HTTPListenAddress = address
	}, app.Options{Model: concludingModel{prompts: prompts}})
	restarted.sessionCookie = first.sessionCookie
	second := &integrationPlane{controlPlane: restarted, api: address, intake: address}
	submit(second, "Which deployment did I mention?")
	submit(second, "What was the previous question?")

	for i, wanted := range []string{"Which deployment did I mention?", "What was the previous question?"} {
		select {
		case prompt := <-prompts:
			encoded, err := json.Marshal(prompt)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(encoded), "Remember the amber deployment") ||
				!strings.Contains(string(encoded), "No cause established.") ||
				!strings.Contains(string(encoded), wanted) {
				t.Fatalf("reply %d lost context or ran out of order: %s", i, encoded)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("no model call for %q", wanted)
		}
	}
	awaitChatMessages(t, second, path, 6)
	status, body = second.call(t, http.MethodGet, second.base(surfaceOrg)+path+"?limit=2", nil)
	var page struct {
		Items []struct{ Sequence int64 }
		Next  string
	}
	decodeInto(t, body, &page)
	if status != http.StatusOK || page.Next == "" || len(page.Items) != 2 ||
		page.Items[0].Sequence != 1 || page.Items[1].Sequence != 2 {
		t.Fatalf("first page = %d: %s", status, body)
	}
	status, body = second.call(t, http.MethodGet, second.base(surfaceOrg)+path+"?limit=2&cursor="+page.Next, nil)
	decodeInto(t, body, &page)
	if status != http.StatusOK || len(page.Items) != 2 || page.Items[0].Sequence != 3 || page.Items[1].Sequence != 4 {
		t.Fatalf("second page = %d: %s", status, body)
	}
}

func awaitChatMessages(t *testing.T, plane *integrationPlane, path string, count int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		var status int
		status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+path, nil)
		if status != http.StatusOK {
			t.Fatalf("read Chat = %d: %s", status, body)
		}
		var history struct {
			Messages []struct{ Role string } `json:"items"`
		}
		decodeInto(t, body, &history)
		if len(history.Messages) == count && history.Messages[count-1].Role == "assistant" {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("waiting for %d visible Chat Messages: %s", count, body)
}

type titleModel struct {
	concludingModel
	started       chan titleRequest
	release       chan struct{}
	fails         bool
	responseError error
	title         string
	replyStarted  chan struct{}
	replyRelease  <-chan struct{}
}

type titleRequest struct {
	prompt []*message.Msg
	done   <-chan struct{}
}

func (m titleModel) awaitTitle(t *testing.T) titleRequest {
	t.Helper()
	select {
	case request := <-m.started:
		return request
	case <-time.After(10 * time.Second):
		t.Fatal("the first Message did not request a title")
		return titleRequest{}
	}
}

func (r titleRequest) wait(t *testing.T) {
	t.Helper()
	select {
	case <-r.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the title request did not finish")
	}
}

func (titleModel) DisableThinkingOptions() []model.CallOption {
	return []model.CallOption{model.WithThinkingDisabled()}
}

func (m titleModel) Chat(ctx context.Context, prompt []*message.Msg, opts ...model.CallOption) (*model.ChatResponse, error) {
	if len(prompt) > 0 && prompt[0].Name == "title" {
		var options model.CallOptions
		for _, option := range opts {
			option(&options)
		}
		if len(options.Tools) != 0 {
			return nil, errors.New("title request offered Tools")
		}
		if options.ThinkingEnable == nil || *options.ThinkingEnable || options.MaxTokens == nil || *options.MaxTokens > 64 {
			return nil, errors.New("title request did not disable thinking and bound its output")
		}
		select {
		case m.started <- titleRequest{prompt: prompt, done: ctx.Done()}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if m.fails {
			return nil, errors.New("title provider failed")
		}
		select {
		case <-m.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		reply := investigationRecap()
		title := m.title
		if title == "" {
			title = "Checkout Releases"
		}
		reply.Content = []message.ContentBlock{message.TextBlock{Type: "text", Text: title}}
		reply.Error = m.responseError
		return reply, nil
	}
	if m.replyStarted != nil {
		select {
		case m.replyStarted <- struct{}{}:
		default:
		}
	}
	if m.replyRelease != nil {
		select {
		case <-m.replyRelease:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return m.concludingModel.Chat(ctx, prompt, opts...)
}

func TestChatTitleUsesFullFirstMessageBeforeReplyAndSurvivesCancellation(t *testing.T) {
	model := titleModel{
		started:      make(chan titleRequest, 1),
		release:      make(chan struct{}),
		replyStarted: make(chan struct{}, 1),
		replyRelease: make(chan struct{}),
	}
	plane, _ := agentPlane(t, model)
	id, _ := plane.openConversation(t, "", "")
	path := plane.base(surfaceOrg) + "/conversations/" + id
	question := strings.Repeat("Here is the context before the actual question. ", 3) +
		"Why did checkout retries increase after the release?"
	status, body := plane.call(t, http.MethodPost, path+"/messages", map[string]string{
		"clientMessageId": uuid.NewString(),
		"text":            question,
	})
	if status != http.StatusAccepted {
		t.Fatalf("send = %d: %s", status, body)
	}
	var accepted struct{ ExecutionID string }
	decodeInto(t, body, &accepted)
	request := model.awaitTitle(t)
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	var jobs int
	if err := conn.QueryRow(t.Context(), `SELECT count(*) FROM river_job
		WHERE kind = 'chat_title' AND state = 'running'
		  AND args = jsonb_build_object('orgId', $1::text, 'conversationId', $2::text)`,
		surfaceOrg, id).Scan(&jobs); err != nil || jobs != 1 {
		t.Fatalf("running Chat title jobs with ID-only arguments = %d: %v", jobs, err)
	}
	if len(request.prompt) != 2 || request.prompt[0].Role != message.RoleSystem || request.prompt[1].Role != message.RoleUser {
		t.Fatalf("title request did not separate instructions and input: %+v", request.prompt)
	}
	if text := request.prompt[1].GetTextContent(""); text == nil || *text != question {
		t.Fatalf("title request lost the full first Message: %v", text)
	}
	select {
	case <-model.replyStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("the reply did not start independently of title generation")
	}
	status, body = plane.call(t, http.MethodGet, path, nil)
	var chat struct{ Title string }
	decodeInto(t, body, &chat)
	if status != http.StatusOK || chat.Title != strings.TrimSpace(question[:72]) {
		t.Fatalf("first Message did not save its fallback before the reply: %d %s", status, body)
	}
	status, body = plane.call(t, http.MethodPost, path+"/executions/"+accepted.ExecutionID+"/cancel", nil)
	if status != http.StatusOK || !strings.Contains(body, `"status":"cancelled"`) {
		t.Fatalf("cancel = %d: %s", status, body)
	}
	close(model.release)
	request.wait(t)
	status, body = plane.call(t, http.MethodGet, path, nil)
	decodeInto(t, body, &chat)
	if status != http.StatusOK || chat.Title != "Checkout Releases" {
		t.Fatalf("reply cancellation stopped the independent title: %d %s", status, body)
	}
	status, body = plane.call(t, http.MethodGet, path+"/messages", nil)
	var history struct{ Items []struct{ Role string } }
	decodeInto(t, body, &history)
	if status != http.StatusOK || len(history.Items) != 1 || history.Items[0].Role != "user" {
		t.Fatalf("naming a Chat required or published a reply: %d %s", status, body)
	}
}

func TestChatKeepsFallbackWhenTitleModelFails(t *testing.T) {
	for _, scenario := range []struct {
		name          string
		callError     bool
		responseError error
	}{
		{name: "call-error", callError: true},
		{name: "partial-response-error", responseError: errors.New("title provider failed after partial output")},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			release := make(chan struct{})
			close(release)
			model := titleModel{
				started:       make(chan titleRequest, 1),
				release:       release,
				fails:         scenario.callError,
				responseError: scenario.responseError,
			}
			plane, _ := agentPlane(t, model)
			id, _ := plane.openConversation(t, "", "")
			path := "/conversations/" + id
			status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path+"/messages",
				map[string]string{"clientMessageId": uuid.NewString(), "text": "Checkout latency"})
			if status != http.StatusAccepted {
				t.Fatalf("send = %d: %s", status, body)
			}
			awaitChatMessages(t, plane, path+"/messages", 2)
			model.awaitTitle(t).wait(t)
			status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+path, nil)
			if status != http.StatusOK || !strings.Contains(body, `"title":"Checkout latency"`) {
				t.Fatalf("read after title model failure = %d: %s", status, body)
			}
		})
	}
}

func TestChatTitleRechecksAuthorAfterModelReturns(t *testing.T) {
	model := titleModel{
		started: make(chan titleRequest, 1),
		release: make(chan struct{}),
	}
	plane, _ := agentPlane(t, model)
	id, _ := plane.openConversation(t, "", "")
	path := "/conversations/" + id
	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "Checkout latency"})
	if status != http.StatusAccepted {
		t.Fatalf("send = %d: %s", status, body)
	}
	request := model.awaitTitle(t)
	awaitChatMessages(t, plane, path+"/messages", 2)
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if _, err := conn.Exec(t.Context(), `UPDATE organization_membership SET role = 'viewer'
		WHERE org_id = $1 AND user_id = (SELECT author_id::uuid FROM conversation_message
		WHERE org_id = $1 AND conversation_id = $2 AND sequence = 1)`, surfaceOrg, id); err != nil {
		t.Fatal(err)
	}
	close(model.release)
	request.wait(t)
	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+path, nil)
	if status != http.StatusOK || !strings.Contains(body, `"title":"Checkout latency"`) {
		t.Fatalf("title published after author lost permission = %d: %s", status, body)
	}
}

func TestChatTitleRedactsProviderSecretBeforeTruncating(t *testing.T) {
	const secret = "canary-title-provider-secret"
	prefix := "Checkout " + strings.Repeat("x", 50) + " "
	release := make(chan struct{})
	close(release)
	model := titleModel{
		started: make(chan titleRequest, 1),
		release: release,
		title:   prefix + secret,
	}
	address := freeAddress(t)
	var dsn string
	running := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = address
		cfg.ModelAPIKey = secret
		dsn = cfg.DatabaseDSN
	}, app.Options{Model: model})
	plane := &integrationPlane{
		controlPlane: running,
		api:          address,
		intake:       address,
		dsn:          dsn,
	}
	id, _ := plane.openConversation(t, "", "")
	path := "/conversations/" + id
	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "Checkout latency"})
	if status != http.StatusAccepted {
		t.Fatalf("send = %d: %s", status, body)
	}
	model.awaitTitle(t).wait(t)
	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+path, nil)
	var chat struct{ Title string }
	decodeInto(t, body, &chat)
	if status != http.StatusOK || chat.Title != prefix+"[redacted]" || strings.Contains(plane.logs.String(), secret) {
		t.Fatalf("title did not redact the provider key before truncation: %d %s", status, body)
	}
}

func TestPreviouslyQueuedChatKeepsFallbackWhenTitleGenerationIsUnavailable(t *testing.T) {
	for _, scenario := range []struct {
		name string
		busy bool
	}{
		{name: "model-fails"},
		{name: "title-worker-busy", busy: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			address := freeAddress(t)
			var dsn string
			initial := startControlPlaneRunning(t, func(cfg *config.Config) {
				cfg.HTTPListenAddress = address
				dsn = cfg.DatabaseDSN
			}, app.Options{})
			plane := &integrationPlane{
				controlPlane: initial,
				api:          address,
				intake:       address,
				dsn:          dsn,
			}
			id, _ := plane.openConversation(t, "", "")
			database := openDatabase(t, dsn)
			signed, err := database.SessionByToken(t.Context(), session.Digest(session.Token(plane.sessionCookie)))
			if err != nil {
				t.Fatal(err)
			}
			principal, err := authz.NewPrincipal(signed.User.ID, signed.Session.ID, signed.User.DisplayName, signed.User.Email, signed.Membership)
			if err != nil {
				t.Fatal(err)
			}
			const titleQueueCapacity = 2
			const blockerText = "Name another Chat"
			if scenario.busy {
				for range titleQueueCapacity {
					blocker, _ := plane.openConversation(t, "", "")
					if _, err := database.AdmitAgentChat(t.Context(), principal, uuid.MustParse(surfaceOrg), uuid.MustParse(blocker), uuid.New(),
						conversation.NewMessage{Text: blockerText}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if _, err := database.AdmitAgentChat(t.Context(), principal, uuid.MustParse(surfaceOrg), uuid.MustParse(id), uuid.New(),
				conversation.NewMessage{Text: "Checkout latency"}); err != nil {
				t.Fatal(err)
			}
			conn, err := pgx.Connect(t.Context(), dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close(context.Background()) })
			if _, err := conn.Exec(t.Context(), `UPDATE conversation SET title = ''
				WHERE org_id = $1 AND conversation_id = $2`, surfaceOrg, id); err != nil {
				t.Fatal(err)
			}
			initial.shutdown()
			release := make(chan struct{})
			if !scenario.busy {
				close(release)
			}
			model := titleModel{
				started:       make(chan titleRequest, titleQueueCapacity+1),
				release:       release,
				responseError: errors.New("title provider failed after release"),
			}
			address = freeAddress(t)
			restarted := startControlPlaneRunning(t, func(cfg *config.Config) {
				cfg.DatabaseDSN = dsn
				cfg.ExecutionWorkers = 1
				cfg.HTTPListenAddress = address
			}, app.Options{Model: model})
			restarted.sessionCookie = initial.sessionCookie
			plane = &integrationPlane{
				controlPlane: restarted,
				api:          address,
				intake:       address,
				dsn:          dsn,
			}
			if scenario.busy {
				for range titleQueueCapacity {
					request := model.awaitTitle(t)
					if text := request.prompt[1].GetTextContent(""); text == nil || *text != blockerText {
						t.Fatal("the queued Chat reached the title provider before the earlier titles occupied the queue")
					}
				}
			}
			path := "/conversations/" + id
			awaitChatMessages(t, plane, path+"/messages", 2)
			if scenario.busy {
				if len(model.started) != 0 {
					t.Fatal("a queued Chat bypassed the occupied title workers")
				}
				close(release)
			}
			model.awaitTitle(t).wait(t)
			status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+path, nil)
			if status != http.StatusOK || !strings.Contains(body, `"title":"Checkout latency"`) {
				t.Fatalf("previously queued Chat lost its title fallback: %d %s", status, body)
			}
		})
	}
}

func TestChatTitleDoesNotBlockRepliesOrReplaceRename(t *testing.T) {
	model := titleModel{
		started: make(chan titleRequest, 2),
		release: make(chan struct{}),
	}
	plane, _ := agentPlane(t, model)
	base := plane.base(surfaceOrg) + "/conversations"
	status, body := plane.call(t, http.MethodPost, base, map[string]string{})
	if status != http.StatusCreated {
		t.Fatalf("opening Chat = %d: %s", status, body)
	}
	var opened struct{ ID string }
	decodeInto(t, body, &opened)
	path := "/conversations/" + opened.ID
	send := func(text string) {
		t.Helper()
		status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path+"/messages",
			map[string]string{"clientMessageId": uuid.NewString(), "text": text})
		if status != http.StatusAccepted {
			t.Fatalf("submitting Message = %d: %s", status, body)
		}
	}
	send("What changed?\n\tIn checkout?")
	request := model.awaitTitle(t)
	awaitChatMessages(t, plane, path+"/messages", 2)
	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+path, nil)
	if status != http.StatusOK || !strings.Contains(body, `"title":"What changed? In checkout?"`) {
		t.Fatalf("fallback title while provider runs = %d: %s", status, body)
	}
	send("Any other changes?")
	awaitChatMessages(t, plane, path+"/messages", 4)
	status, body = plane.call(t, http.MethodPatch, plane.base(surfaceOrg)+path, map[string]string{"title": "What changed? In checkout?"})
	if status != http.StatusNoContent || body != "" {
		t.Fatalf("rename = %d: %s", status, body)
	}
	close(model.release)
	request.wait(t)
	plane.shutdown()

	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	var title string
	err = conn.QueryRow(t.Context(), `SELECT title FROM conversation
		WHERE org_id = $1 AND conversation_id = $2`, surfaceOrg, opened.ID).Scan(&title)
	if err != nil || title != "What changed? In checkout?" {
		t.Fatalf("stored title after generation = %q: %v", title, err)
	}
	if len(model.started) != 0 {
		t.Fatal("a follow-up requested a title")
	}
}

func TestChatTitlesRunConcurrentlyWithOneExecutionWorker(t *testing.T) {
	model := titleModel{
		started: make(chan titleRequest, 2),
		release: make(chan struct{}),
	}
	defer close(model.release)
	plane, _ := agentPlane(t, model)
	startTitle := func(question string) titleRequest {
		t.Helper()
		id, _ := plane.openConversation(t, "", "")
		status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/conversations/"+id+"/messages",
			map[string]string{"clientMessageId": uuid.NewString(), "text": question})
		if status != http.StatusAccepted {
			t.Fatalf("submitting Message = %d: %s", status, body)
		}
		return model.awaitTitle(t)
	}

	first := startTitle("What changed in checkout?")
	startTitle("What changed in billing?")
	select {
	case <-first.done:
		t.Fatal("the second title waited for the first despite a separate River queue")
	default:
	}
}
func TestChatAskUserParksAndResumesTheAcceptedExecution(t *testing.T) {
	var modelCalls atomic.Int32
	note := "Grant permission to query the revoked metrics Integration. " + strings.Repeat("x", 9000)
	questioner := recoveryFixtureModel(t, serveWebAskUser(t, &modelCalls, note))
	plane, _ := agentPlane(t, questioner)
	org := uuid.MustParse(surfaceOrg)
	db := openDatabase(t, plane.dsn)
	signed, err := db.SessionByToken(t.Context(), session.Digest(session.Token(plane.sessionCookie)))
	if err != nil {
		t.Fatal(err)
	}
	principal, err := authz.NewPrincipal(signed.User.ID, signed.Session.ID, signed.User.DisplayName, signed.User.Email, signed.Membership)
	if err != nil {
		t.Fatal(err)
	}
	var providerCalls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		providerCalls.Add(1)
		http.Error(w, "unexpected fixture provider call", http.StatusBadRequest)
	}))
	t.Cleanup(provider.Close)
	integration, err := db.CreateIntegration(t.Context(), principal, org, integrations.NewIntegration{
		Provider: "prometheus", Name: "Rollout metrics",
		Configuration: map[string]any{"url": provider.URL},
		Verification:  &integrations.Verification{Status: integrations.StatusVerified, Grants: []string{"prometheus:query"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	chat, _ := plane.openConversation(t, "Clarify rollout scope", "")
	projects := plane.base(surfaceOrg) + "/projects"
	code, created := plane.call(t, http.MethodPost, projects, map[string]string{"name": "Rollouts", "instructions": "initial-project-hint"})
	if code != 201 {
		t.Fatal(created)
	}
	var project struct{ ID string }
	decodeInto(t, created, &project)
	if code, body := plane.call(t, http.MethodPatch, plane.base(surfaceOrg)+"/conversations/"+chat, map[string]string{"projectId": project.ID}); code != 204 {
		t.Fatal(body)
	}
	path := plane.base(surfaceOrg) + "/conversations/" + chat
	status, body := plane.call(t, http.MethodPost, path+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "Check the rollout."})
	var admission struct{ ExecutionID, EventsURL string }
	decodeInto(t, body, &admission)
	if status != http.StatusAccepted || admission.ExecutionID == "" {
		t.Fatalf("accepted Chat = %d %s", status, body)
	}
	address := path + "/executions/" + admission.ExecutionID
	var pending struct {
		Status       string
		PendingInput *struct {
			OccurrenceID string
			Questions    []struct{ Question string }
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, body = plane.call(t, http.MethodGet, address, nil)
		decodeInto(t, body, &pending)
		if status != http.StatusOK || pending.Status == "failed" || time.Now().After(deadline) {
			t.Fatalf("Chat did not park for AskUser: %d %s", status, body)
		}
		if pending.Status == "needs_input" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if pending.PendingInput == nil || pending.PendingInput.OccurrenceID == "" ||
		len(pending.PendingInput.Questions) != 1 || pending.PendingInput.Questions[0].Question != "Which region?" {
		t.Fatalf("parked snapshot = %s", body)
	}
	occurrence := pending.PendingInput.OccurrenceID
	if code, body := plane.call(t, http.MethodPatch, projects+"/"+project.ID, map[string]string{"instructions": "updated-project-hint"}); code != 204 {
		t.Fatal(body)
	}
	if code, body := plane.call(t, http.MethodPost, path+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "Check the next rollout too."}); code != http.StatusAccepted ||
		!strings.Contains(body, `"status":"queued"`) {
		t.Fatalf("queue follow-up = %d %s", code, body)
	}

	start := func(options app.Options) *integrationPlane {
		t.Helper()
		listen := freeAddress(t)
		process := startControlPlaneRunning(t, func(cfg *config.Config) {
			cfg.DatabaseDSN, cfg.HTTPListenAddress = plane.dsn, listen
			cfg.ExecutionWorkers = 1
		}, options)
		process.sessionCookie = plane.sessionCookie
		return &integrationPlane{controlPlane: process, api: listen, dsn: plane.dsn}
	}
	plane.shutdown()
	restarted := start(app.Options{})
	response := openSnapshotStream(t, restarted, admission.EventsURL)
	scanner := bufio.NewScanner(response.Body)
	var reconnected string
	for scanner.Scan() {
		if data, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
			reconnected = data
			break
		}
	}
	_ = response.Body.Close()
	if !strings.Contains(reconnected, occurrence) || !strings.Contains(reconnected, `"status":"needs_input"`) ||
		modelCalls.Load() != 1 {
		t.Fatalf("restart changed the pending occurrence: %q (calls=%d)", reconnected, modelCalls.Load())
	}

	address = restarted.base(surfaceOrg) + "/conversations/" + chat + "/executions/" + admission.ExecutionID
	answer := func(option string) map[string]any {
		return map[string]any{"occurrenceId": occurrence, "answers": []map[string]any{{"question": "Which region?", "selected": []string{option},
			"other": note}}}
	}
	answerURL := address + "/input"
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	execute := func(sql string, parameters ...any) {
		t.Helper()
		if _, err := conn.Exec(t.Context(), sql, parameters...); err != nil {
			t.Fatal(err)
		}
	}

	token, digest, err := session.NewToken()
	if err != nil {
		t.Fatal(err)
	}
	otherID := uuid.New()
	execute(`INSERT INTO app_user (user_id, issuer, subject, email) VALUES ($1, 'ask-user-fixture', $2, 'other@example.test')`,
		otherID, otherID.String())
	execute(`INSERT INTO organization_membership (org_id, user_id, role) VALUES ($1, $2, 'editor')`, surfaceOrg, otherID)
	execute(`INSERT INTO session (user_id, credential_digest, created_at, expires_at) VALUES ($1, $2, now(), now() + interval '1 hour')`, otherID, digest)
	other := *restarted
	other.controlPlane = &controlPlane{sessionCookie: string(token)}
	if code, body := other.call(t, http.MethodGet, address, nil); code != http.StatusOK || strings.Contains(body, "pendingInput") {
		t.Fatalf("other respondent can see the question: %d %s", code, body)
	}
	if code, body := other.call(t, http.MethodPost, answerURL, answer("West")); code != http.StatusNotFound {
		t.Fatalf("other respondent can answer: %d %s", code, body)
	}

	setRole := func(role string) {
		execute(`UPDATE organization_membership SET role = $1
			WHERE org_id = $2 AND user_id = (SELECT user_id FROM session WHERE credential_digest = $3)`,
			role, surfaceOrg, session.Digest(session.Token(restarted.sessionCookie)))
	}
	setRole("viewer")
	if code, body := restarted.call(t, http.MethodGet, address, nil); code != http.StatusOK || strings.Contains(body, "pendingInput") {
		t.Fatalf("downgraded respondent can see the question: %d %s", code, body)
	}
	if code, body := restarted.call(t, http.MethodPost, answerURL, answer("West")); code != http.StatusForbidden {
		t.Fatalf("downgraded respondent can answer: %d %s", code, body)
	}
	setRole("admin")
	oversized := answer("West")
	oversized["answers"].([]map[string]any)[0]["other"] = strings.Repeat("x", 32<<10)
	if code, body := restarted.call(t, http.MethodPost, answerURL, oversized); code != http.StatusBadRequest {
		t.Fatalf("oversized clarification answer = %d %s", code, body)
	}
	execute(`UPDATE integration SET verification_grants = '{}' WHERE org_id = $1 AND integration_id = $2`, org, integration.ID)
	if code, body := restarted.call(t, http.MethodPost, answerURL, answer("elsewhere")); code != http.StatusBadRequest {
		t.Fatalf("invalid SDK answer = %d %s", code, body)
	}
	for range 2 {
		if status, body = restarted.call(t, http.MethodPost, answerURL, answer("West")); status != http.StatusAccepted {
			t.Fatalf("answer = %d %s", status, body)
		}
	}
	if code, body := restarted.call(t, http.MethodPost, answerURL, answer("East")); code != http.StatusConflict {
		t.Fatalf("conflicting retry = %d %s", code, body)
	}
	if code, body := restarted.call(t, http.MethodGet, address, nil); code != http.StatusOK ||
		!strings.Contains(body, `"status":"queued"`) || strings.Contains(body, "pendingInput") || modelCalls.Load() != 1 {
		t.Fatalf("committed answer without a worker = %d %s (calls=%d)", code, body, modelCalls.Load())
	}
	restarted.shutdown()

	running := start(app.Options{Model: questioner})
	awaitChatMessages(t, running, "/conversations/"+chat+"/messages", 4)
	address = running.base(surfaceOrg) + "/conversations/" + chat + "/executions/" + admission.ExecutionID
	status, body = running.call(t, http.MethodGet, address, nil)
	if status != http.StatusOK || !strings.Contains(body, "The West rollout was selected.") ||
		strings.Contains(body, "pendingInput") || modelCalls.Load() != 4 {
		t.Fatalf("same Chat did not resume before queued work: %d %s, calls=%d", status, body, modelCalls.Load())
	}
	status, body = running.call(t, http.MethodPost, address+"/input", answer("West"))
	if status != http.StatusAccepted {
		t.Fatalf("retry after consumption and completion = %d %s", status, body)
	}
	if providerCalls.Load() != 0 {
		t.Fatal("the answer restored the revoked Integration grant")
	}
	var leaked bool
	if err := conn.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM agent_checkpoint WHERE org_id=$1 AND conversation_id=$2 AND state::text LIKE '%-project-hint%')`, org, chat).Scan(&leaked); err != nil || leaked {
		t.Fatalf("Project instructions persisted in the Conversation checkpoint: %v, %v", leaked, err)
	}
	var acceptedEvents int
	err = conn.QueryRow(t.Context(), `SELECT count(*) FROM audit_event
		WHERE org_id = $1 AND action = $2 AND target_id = $3
		  AND detail = jsonb_build_object('executionId', $4::text, 'occurrenceId', $5::text)`,
		org, audit.ActionChatInputAnswered, chat, admission.ExecutionID, occurrence).Scan(&acceptedEvents)
	if err != nil || acceptedEvents != 1 {
		t.Fatalf("audit events for the accepted answer = %d, %v", acceptedEvents, err)
	}
	if code, body := running.call(t, http.MethodDelete, running.base(surfaceOrg)+"/conversations/"+chat, nil); code != http.StatusNoContent {
		t.Fatalf("delete completed Chat = %d %s", code, body)
	}
	var receiptRetained bool
	err = conn.QueryRow(t.Context(), `SELECT pending_input IS NOT NULL FROM agent_execution WHERE org_id = $1 AND execution_id = $2`,
		org, admission.ExecutionID).Scan(&receiptRetained)
	if err != nil || receiptRetained {
		t.Fatalf("receipt after Conversation deletion = %t, %v", receiptRetained, err)
	}
}

func serveWebAskUser(t *testing.T, calls *atomic.Int32, note string) http.HandlerFunc {
	const queued = "Check the next rollout too."
	return func(w http.ResponseWriter, r *http.Request) {
		request, ok := readRecoveryProviderRequest(t, w, r)
		if !ok {
			return
		}
		call := calls.Add(1)
		encoded, err := json.Marshal(request.Messages)
		expected := "initial-project-hint"
		if call > 1 {
			expected = "updated-project-hint"
		}
		if err != nil || strings.Count(string(encoded), "-project-hint") != 1 || !strings.Contains(string(encoded), expected) {
			t.Errorf("wrong Project guidance on AskUser call %d", call)
		}
		if call == 1 && request.offers("AskUser") && request.offers("prometheus_query") {
			writeRecoveryTool(w, true, "ask-region", "AskUser", `{"questions":[{"question":"Which region?","header":"Region","options":[{"label":"West","description":"Western region"},{"label":"East","description":"Eastern region"}]}]}`)
			return
		}
		if call > 1 && !request.offers("prometheus_query") {
			var queuedInput, answered, denied bool
			for _, msg := range request.Messages {
				if msg.Role == "user" && strings.Contains(string(msg.Content), queued) {
					queuedInput = true
				}
				if msg.Role != "tool" {
					continue
				}
				var output string
				_ = json.Unmarshal(msg.Content, &output)
				answered = answered || (msg.ToolCallID == "ask-region" && strings.Contains(output, "West") && strings.Contains(output, note))
				denied = denied || (msg.ToolCallID == "disallowed-operation" && strings.Contains(output, "not found or not active"))
			}
			switch {
			case call == 2 && !queuedInput && answered:
				writeRecoveryTool(w, true, "disallowed-operation", "prometheus_query", `{"input":{"query":"up"}}`)
				return
			case call == 3 && !queuedInput && denied:
				writeRecoveryText(w, "The West rollout was selected.")
				return
			case call == 4 && queuedInput:
				writeRecoveryText(w, "No cause established.")
				return
			}
		}
		t.Errorf("unexpected AskUser model request %d", call)
		w.WriteHeader(http.StatusBadRequest)
	}
}
