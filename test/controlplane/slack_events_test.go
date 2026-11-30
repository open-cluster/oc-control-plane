package controlplane

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	intake "github.com/open-cluster/oc-control-plane/internal/webhooks"
)

const slackSigningSecret = "the-slack-signing-secret"

type slackReplyModel struct {
	bufferedModel
	calls   atomic.Int32
	release <-chan struct{}
}

func (m *slackReplyModel) Chat(ctx context.Context, _ []*message.Msg, _ ...model.CallOption) (*model.ChatResponse, error) {
	m.calls.Add(1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.release:
		return &model.ChatResponse{Content: []message.ContentBlock{
			message.TextBlock{Type: "text", Text: "The committed Slack answer."},
		}}, nil
	}
}

func TestSlackNativeReplyRetriesKnownMessageWithoutAnotherModelCall(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	release := make(chan struct{})
	acceptedPost := make(chan struct{}, 2)
	var posts, updates, finalUpdates atomic.Int32
	vendor.mu.Lock()
	vendor.reply = func(writer http.ResponseWriter, request *http.Request) {
		if err := request.ParseForm(); err != nil {
			t.Error(err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		switch request.URL.Path {
		case "/chat.postMessage":
			posts.Add(1)
			if request.PostFormValue("channel") != "CDELIVERY" || request.PostFormValue("thread_ts") != "1.1" {
				t.Error("posted outside the originating thread")
			}
			_, _ = io.WriteString(writer, `{"ok":true,"ts":"2.1"}`)
			acceptedPost <- struct{}{}
		case "/chat.update":
			updates.Add(1)
			if request.PostFormValue("ts") != "2.1" {
				t.Error("update did not address the persisted reply")
			}
			text := request.PostFormValue("text")
			if text == "The committed Slack answer." {
				if finalUpdates.Add(1) == 1 {
					writer.WriteHeader(http.StatusBadGateway)
					return
				}
			} else if !strings.HasPrefix(text, "Working on this reply…") {
				t.Errorf("unexpected reply text %q", text)
			}
			_, _ = io.WriteString(writer, `{"ok":true,"ts":"2.1"}`)
		default:
			t.Errorf("unexpected Slack delivery request %s", request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	}
	vendor.mu.Unlock()

	agent := &slackReplyModel{release: release}
	plane := startSlackEventPlaneWithOptions(t, vendor, app.Options{Model: agent})
	plane.connectWorkspace(t)
	if status, body := plane.deliverEvent(t, mention("<@U0BOT> what changed?", "CDELIVERY", "1.1", "", "U9SRE")); status != http.StatusAccepted {
		t.Fatalf("Slack admission = %d: %s", status, body)
	}
	select {
	case <-acceptedPost:
	case <-time.After(9 * time.Second):
		t.Fatal("the running Chat did not post any progress")
	}
	// Let another delivery pass see the same running snapshot before the model returns.
	time.Sleep(2 * time.Second)
	if posts.Load() != 1 || updates.Load() != 0 {
		t.Fatalf("unchanged progress was delivered again: posts=%d updates=%d", posts.Load(), updates.Load())
	}
	close(release)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	database, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	for {
		var delivered, completed bool
		err := database.QueryRow(ctx, `SELECT
			EXISTS (SELECT 1 FROM slack_reply WHERE org_id = $1 AND status = 3 AND stream_ts = '2.1'),
			EXISTS (SELECT 1 FROM agent_execution WHERE org_id = $1 AND status = 'completed')`, surfaceOrg).
			Scan(&delivered, &completed)
		if err == nil && delivered {
			if !completed || posts.Load() != 1 || finalUpdates.Load() != 2 || agent.calls.Load() != 1 {
				t.Fatalf("completed=%t posts=%d final updates=%d model calls=%d", completed, posts.Load(), finalUpdates.Load(), agent.calls.Load())
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Slack reply did not recover: %v", err)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

type slackEventPlane struct {
	*integrationPlane
	intake string
	dsn    string
}

func startSlackEventPlane(t *testing.T, vendor *vendorFake) *slackEventPlane {
	t.Helper()
	return startSlackEventPlaneWithOptions(t, vendor,
		app.Options{Model: &blockingModel{}})
}

func startSlackEventPlaneWithOptions(
	t *testing.T, vendor *vendorFake, options app.Options, adjust ...func(*config.Config),
) *slackEventPlane {
	t.Helper()

	apiAddress := freeAddress(t)
	intakeAddress := apiAddress
	var dsn string
	options.SlackAPIURL = vendor.URL
	plane := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = apiAddress
		cfg.SlackClientID = "4444.5555"
		cfg.SlackClientSecret = "the-slack-client-secret"
		cfg.SlackSigningSecret = slackSigningSecret
		cfg.PublicURL = "http://" + apiAddress
		dsn = cfg.DatabaseDSN
		for _, apply := range adjust {
			apply(cfg)
		}
	}, options)
	return &slackEventPlane{
		integrationPlane: &integrationPlane{controlPlane: plane, api: apiAddress},
		intake:           intakeAddress,
		dsn:              dsn,
	}
}

type slackQuestionModel struct {
	bufferedModel
	calls atomic.Int32
}

func (m *slackQuestionModel) Chat(_ context.Context, prompt []*message.Msg, options ...model.CallOption) (*model.ChatResponse, error) {
	if m.calls.Add(1) == 1 {
		var offered model.CallOptions
		for _, option := range options {
			option(&offered)
		}
		for _, one := range offered.Tools {
			if one.Function.Name == "AskUser" {
				return toolResponse("slack-region", "AskUser", `{"questions":[
					{"question":"Which region?","header":"Region","options":[{"label":"West","description":"Western region"},{"label":"East","description":"Eastern region"}]},
					{"question":"Which components?","header":"Components","multi_select":true,"options":[{"label":"API","description":"HTTP API"},{"label":"Relay","description":"Relay job delivery"}]}
				]}`), nil
			}
		}
		return nil, errors.New("Slack did not offer AskUser")
	}
	for _, msg := range prompt {
		for _, item := range msg.Content {
			if result, ok := item.(message.ToolResultBlock); ok && result.ID == "slack-region" &&
				result.State == message.ToolResultSuccess && strings.Contains(result.GetOutputText(), "West") &&
				strings.Contains(result.GetOutputText(), `"selected":["API","Relay"]`) && strings.Contains(result.GetOutputText(), "After handoff") {
				return &model.ChatResponse{IsLast: true, StopReason: model.StopReasonStop,
					Content: []message.ContentBlock{message.TextBlock{Type: "text", Text: "Using West."}}}, nil
			}
		}
	}
	return nil, errors.New("the answer did not resume the same native Tool call")
}

func TestSlackAskUserResumesOnlyTheOriginatingRespondent(t *testing.T) {
	testSlackAskUser(t, false)
}

func TestSlackAskUserCanBeCancelledByTheOriginatingRespondent(t *testing.T) {
	testSlackAskUser(t, true)
}

func testSlackAskUser(t *testing.T, cancelReply bool) {
	t.Helper()
	actionID, finalText := "opencluster_ask_user", "Using West."
	if cancelReply {
		actionID, finalText = "opencluster_cancel_reply", "This reply was cancelled."
	}
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read,chat:write")
	question, opened, final := make(chan string, 1), make(chan string, 1), make(chan struct{}, 1)
	vendor.mu.Lock()
	vendor.reply = func(writer http.ResponseWriter, request *http.Request) {
		if err := request.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if request.URL.Path == "/views.open" {
			var view struct {
				Metadata string `json:"private_metadata"`
			}
			if err := json.Unmarshal([]byte(request.PostFormValue("view")), &view); err != nil || view.Metadata == "" {
				t.Errorf("Slack did not receive a correlated modal: %v", err)
			}
			opened <- view.Metadata
			_, _ = io.WriteString(writer, `{"ok":true}`)
			return
		}
		var blocks []struct {
			Elements []struct {
				Action string `json:"action_id"`
				Value  string `json:"value"`
			} `json:"elements"`
		}
		_ = json.Unmarshal([]byte(request.PostFormValue("blocks")), &blocks)
		for _, block := range blocks {
			for _, action := range block.Elements {
				if action.Action == actionID {
					question <- action.Value
				}
			}
		}
		if request.PostFormValue("text") == finalText {
			final <- struct{}{}
		}
		_, _ = io.WriteString(writer, `{"ok":true,"ts":"2.1"}`)
	}
	vendor.mu.Unlock()
	agent := &slackQuestionModel{}
	plane := startSlackEventPlaneWithOptions(t, vendor, app.Options{Model: agent}, func(cfg *config.Config) {
		cfg.SlackInteractivity = true
	})
	plane.connectWorkspace(t)
	if status, body := plane.deliverEvent(t, mention("<@U0BOT> choose a region", "CASK", "1.1", "", "U9SRE")); status != http.StatusAccepted {
		t.Fatalf("Slack admission = %d: %s", status, body)
	}
	var action string
	select {
	case action = <-question:
	case <-time.After(9 * time.Second):
		t.Fatal("Slack did not render the pending question")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	persisted, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = persisted.Close(context.Background()) }()
	for {
		var delivered bool
		err := persisted.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM slack_reply WHERE org_id = $1 AND stream_ts = '2.1')`, surfaceOrg).Scan(&delivered)
		if err != nil || ctx.Err() != nil {
			t.Fatalf("the Slack reply timestamp did not reach PostgreSQL: %v", err)
		}
		if delivered {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := persisted.Exec(t.Context(), `UPDATE agent_execution SET created_at = clock_timestamp() - interval '25 hours',
		pending_input = pending_input || jsonb_build_object('waitingSince', clock_timestamp() - interval '25 hours')
		WHERE org_id = $1 AND status = 'needs_input'`, surfaceOrg); err != nil {
		t.Fatal(err)
	}
	interact := func(payload map[string]any) string {
		t.Helper()
		if payload["type"] == "block_actions" {
			payload["api_app_id"] = "A0OPENCLUSTER"
		}
		if payload["team"] == nil {
			payload["team"] = map[string]string{"id": "T0ACME"}
		}
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		body := url.Values{"payload": {string(encoded)}}.Encode()
		stamp := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(slackSigningSecret))
		_, _ = io.WriteString(mac, "v0:"+stamp+":"+body)
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
			"http://"+plane.intake+intake.SlackEventsPath, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.Header.Set(slack.SignatureHeader, "v0="+hexOf(mac.Sum(nil)))
		request.Header.Set(slack.TimestampHeader, stamp)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("Slack interaction = %d", response.StatusCode)
		}
		reply, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return string(reply)
	}
	button := map[string]any{
		"type": "block_actions", "trigger_id": "fixture-trigger", "user": map[string]string{"id": "U9SRE"},
		"container": map[string]string{"type": "message", "channel_id": "CASK", "message_ts": "2.1"},
		"message":   map[string]string{"ts": "2.1", "thread_ts": "9.9"},
		"actions":   []map[string]string{{"action_id": actionID, "value": action}},
	}
	interact(button)
	select {
	case <-opened:
		t.Fatal("a different Slack thread opened the question")
	default:
	}
	button["message"] = map[string]string{"ts": "2.1", "thread_ts": "1.1"}
	if cancelReply {
		button["user"] = map[string]string{"id": "UOTHER"}
		interact(button)
		var waiting bool
		if err := persisted.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM agent_execution WHERE org_id = $1 AND status = 'needs_input')`, surfaceOrg).Scan(&waiting); err != nil || !waiting {
			t.Fatalf("another respondent changed the pending execution: %t %v", waiting, err)
		}
		button["user"] = map[string]string{"id": "U9SRE"}
		interact(button)
		interact(button)
		select {
		case <-final:
		case <-time.After(8 * time.Second):
			t.Fatal("the designated respondent could not cancel the pending reply")
		}
		if agent.calls.Load() != 1 {
			t.Fatalf("cancellation invoked the model again: %d calls", agent.calls.Load())
		}
		return
	}
	interact(button)
	var metadata string
	select {
	case metadata = <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("the verified message button did not open a modal")
	}
	answerView := map[string]any{"callback_id": "opencluster_ask_user", "private_metadata": metadata}
	validState := map[string]any{"values": map[string]any{
		"question_0": map[string]any{"selected": map[string]any{"selected_option": map[string]string{"value": "0"}}},
		"question_1": map[string]any{"selected": map[string]any{"selected_options": []map[string]string{{"value": "0"}, {"value": "1"}}}},
		"other_1":    map[string]any{"other": map[string]string{"value": "After handoff"}},
	}}
	answerView["state"] = validState
	answer := map[string]any{
		"type": "view_submission", "user": map[string]string{"id": "UOTHER"},
		"view": answerView,
	}
	interact(answer)
	answer["user"] = map[string]string{"id": "U9SRE"}
	answer["team"] = map[string]string{"id": "TOTHER"}
	interact(answer)
	delete(answer, "team")
	delete(answerView, "state")
	if response := interact(answer); !strings.Contains(response, `"response_action":"errors"`) {
		t.Fatalf("the invalid form was not rejected with Slack validation feedback: %s", response)
	}
	var stillWaiting bool
	if err := persisted.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM agent_execution WHERE org_id = $1 AND status = 'needs_input')`, surfaceOrg).Scan(&stillWaiting); err != nil || !stillWaiting {
		t.Fatalf("invalid Slack interactions changed the waiting execution: %t %v", stillWaiting, err)
	}
	answerView["state"] = validState
	interact(answer)
	interact(answer)
	select {
	case <-final:
	case <-time.After(8 * time.Second):
		t.Fatal("the designated answer did not reach the final Slack message")
	}
	if agent.calls.Load() != 2 {
		t.Fatalf("model calls = %d, want a question and one resumed answer", agent.calls.Load())
	}
}

func (p *slackEventPlane) deliverEvent(t *testing.T, body string) (int, string) {
	t.Helper()
	return p.deliverEventSignedAt(t, body, body, time.Now())
}

func (p *slackEventPlane) deliverEventSignedAt(
	t *testing.T, signedBody, sentBody string, at time.Time,
) (int, string) {
	t.Helper()

	stamp := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(slackSigningSecret))
	mac.Write([]byte("v0:" + stamp + ":" + signedBody))
	signature := "v0=" + hexOf(mac.Sum(nil))

	return p.postEvent(t, sentBody, map[string]string{
		slack.SignatureHeader: signature,
		slack.TimestampHeader: stamp,
	})
}

func (p *slackEventPlane) postEvent(
	t *testing.T, body string, headers map[string]string,
) (int, string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://"+p.intake+intake.SlackEventsPath, bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("building the event: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	for name, value := range headers {
		request.Header.Set(name, value)
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("delivering the event: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading the answer: %v", err)
	}
	return response.StatusCode, string(answer)
}

func hexOf(sum []byte) string {
	const digits = "0123456789abcdef"
	encoded := make([]byte, 0, len(sum)*2)
	for _, b := range sum {
		encoded = append(encoded, digits[b>>4], digits[b&0x0f])
	}
	return string(encoded)
}

func mention(text, channel, ts, threadTS, user string) string {
	thread := ""
	if threadTS != "" {
		thread = `"thread_ts":"` + threadTS + `",`
	}
	return `{"type":"event_callback","api_app_id":"A0OPENCLUSTER","team_id":"T0ACME",` +
		`"event_id":"Ev` + ts + `","event":{"type":"app_mention","channel":"` + channel +
		`","ts":"` + ts + `",` + thread + `"user":"` + user + `","text":"` + text + `"}}`
}

func (p *slackEventPlane) conversationsIn(t *testing.T) []struct {
	ID       string
	Source   string
	Subject  string
	Messages int
} {
	t.Helper()
	ctx := context.Background()

	database, err := pgx.Connect(ctx, p.dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = database.Close(ctx) }()

	rows, err := database.Query(ctx, `
		SELECT c.conversation_id, c.source, c.title,
		       (SELECT count(*) FROM conversation_message m
		         WHERE m.org_id = c.org_id AND m.conversation_id = c.conversation_id)
		  FROM conversation c
		 WHERE c.org_id = $1
		 ORDER BY c.created_at`, surfaceOrg)
	if err != nil {
		t.Fatalf("reading conversations: %v", err)
	}
	defer rows.Close()

	var found []struct {
		ID       string
		Source   string
		Subject  string
		Messages int
	}
	for rows.Next() {
		var one struct {
			ID       string
			Source   string
			Subject  string
			Messages int
		}
		if err := rows.Scan(&one.ID, &one.Source, &one.Subject, &one.Messages); err != nil {
			t.Fatalf("scanning a conversation: %v", err)
		}
		found = append(found, one)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading conversations: %v", err)
	}
	return found
}

func (p *slackEventPlane) connectWorkspace(t *testing.T) {
	t.Helper()

	status, landed := connectSlack(t, p.integrationPlane, "the-authorization-code")
	if status != http.StatusOK {
		t.Fatalf("connecting the workspace = %d: %s", status, landed)
	}
}

func TestSlackEvents_AnActionableMentionRequiresAnAgentBeforeAcceptance(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlaneWithOptions(t, vendor, app.Options{})

	challenge := `{"type":"url_verification","challenge":"available-without-agent"}`
	if status, body := plane.deliverEvent(t, challenge); status != http.StatusOK ||
		!strings.Contains(body, "available-without-agent") {
		t.Fatalf("challenge without an Agent = %d: %s", status, body)
	}
	unsigned := mention("<@U0BOT> forged", "C0INCIDENTS", "1700000010.1", "", "U9SRE")
	if status, body := plane.postEvent(t, unsigned, nil); status != http.StatusUnauthorized {
		t.Fatalf("unsigned mention without an Agent = %d: %s", status, body)
	}
	unknown := `{"type":"event_callback","api_app_id":"A0OPENCLUSTER","team_id":"T0UNKNOWN",` +
		`"event_id":"EvUnknown","event":{"type":"app_mention","channel":"C0INCIDENTS",` +
		`"ts":"1700000011.1","user":"U9SRE","text":"<@U0BOT> unknown"}}`
	if status, body := plane.deliverEvent(t, unknown); status != http.StatusOK {
		t.Fatalf("unknown installation without an Agent = %d: %s", status, body)
	}

	plane.connectWorkspace(t)
	direct := `{"type":"event_callback","api_app_id":"A0OPENCLUSTER","team_id":"T0ACME",` +
		`"event_id":"EvDirectNoAgent","event":{"type":"message","channel":"D0PRIVATE",` +
		`"channel_type":"im","ts":"1700000012.1","user":"U9SRE","text":"ignore me"}}`
	if status, body := plane.deliverEvent(t, direct); status != http.StatusOK {
		t.Fatalf("ignored event without an Agent = %d: %s", status, body)
	}

	actionable := mention("<@U0BOT> why is checkout failing?", "C0INCIDENTS",
		"1700000013.1", "", "U9SRE")
	if status, body := plane.deliverEvent(t, actionable); status != http.StatusServiceUnavailable {
		t.Fatalf("actionable mention without an Agent = %d: %s", status, body)
	}

	database, err := pgx.Connect(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	var deliveries, conversations, messages, work, investigations int
	err = database.QueryRow(context.Background(), `SELECT
		(SELECT count(*) FROM webhook_delivery WHERE org_id = $1),
		(SELECT count(*) FROM conversation WHERE org_id = $1),
		(SELECT count(*) FROM conversation_message WHERE org_id = $1),
		(SELECT count(*) FROM slack_message_work WHERE org_id = $1),
		(SELECT count(*) FROM investigation WHERE org_id = $1)`, surfaceOrg).
		Scan(&deliveries, &conversations, &messages, &work, &investigations)
	if err != nil {
		t.Fatal(err)
	}
	if deliveries != 0 || conversations != 0 || messages != 0 || work != 0 || investigations != 0 {
		t.Fatalf("refused Slack mention persisted deliveries=%d Conversations=%d Messages=%d work=%d Investigations=%d",
			deliveries, conversations, messages, work, investigations)
	}
}

func TestSlackEvents_AMentionOpensAConversationInItsThread(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	status, answer := plane.deliverEvent(t,
		mention("<@U0BOT> why is checkout failing?", "C0INCIDENTS", "1700000001.1", "", "U9SRE"))
	if status != http.StatusAccepted {
		t.Fatalf("a mention answered %d: %s", status, answer)
	}

	found := plane.conversationsIn(t)
	if len(found) != 1 {
		t.Fatalf("a mention produced %d conversations, want one: %+v", len(found), found)
	}
	if found[0].Source != "slack" {
		t.Errorf("the Conversation source = %q, want slack", found[0].Source)
	}
	if found[0].Subject != "why is checkout failing?" {
		t.Errorf("subject = %q; the mention markup is not the question", found[0].Subject)
	}
	if found[0].Messages != 1 {
		t.Errorf("the conversation holds %d messages, want the question", found[0].Messages)
	}
	status, answer = plane.call(t, http.MethodGet,
		plane.base(surfaceOrg)+"/conversations/"+found[0].ID, nil)
	if status != http.StatusNotFound {
		t.Fatalf("web read of a private Slack Conversation = %d: %s", status, answer)
	}

	ctx := t.Context()
	database, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(ctx) }()
	var role int16
	var author string
	err = database.QueryRow(ctx, `
		SELECT role, author_id FROM conversation_message
		 WHERE org_id = $1 AND conversation_id = $2`, surfaceOrg, found[0].ID).Scan(&role, &author)
	if err != nil || role != int16(conversation.RoleUser) || author != "U9SRE" {
		t.Fatalf("stored Slack Message role = %d, author = %q, err = %v", role, author, err)
	}
	var chats, investigations int
	var executionID string
	err = database.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM agent_execution e
		 JOIN conversation_message m ON (m.org_id, m.conversation_id, m.sequence) =
		     (e.org_id, e.conversation_id, e.message_sequence)
		 WHERE e.org_id = $1 AND e.conversation_id = $2 AND m.role = 1),
		(SELECT count(*) FROM investigation WHERE org_id = $1),
		coalesce((SELECT execution_id::text FROM agent_execution WHERE org_id = $1 AND conversation_id = $2 LIMIT 1), '')`,
		surfaceOrg, found[0].ID).Scan(&chats, &investigations, &executionID)
	if err != nil || chats != 1 || investigations != 0 {
		t.Fatalf("signed mention produced %d Chat executions and %d Investigations: %v", chats, investigations, err)
	}
	path := plane.base(surfaceOrg) + "/conversations/" + found[0].ID + "/executions/" + executionID
	if status, body := plane.call(t, http.MethodGet, path, nil); status != http.StatusNotFound {
		t.Fatalf("web execution snapshot of a private Slack Conversation = %d: %s", status, body)
	}
}

func TestSlackEvents_ADirectMessageDoesNotOpenAConversation(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	body := `{"type":"event_callback","api_app_id":"A0OPENCLUSTER","team_id":"T0ACME",` +
		`"event_id":"EvDirectMessage","event":{"type":"message","channel":"D0PRIVATE",` +
		`"channel_type":"im","ts":"1700000099.1","user":"U9SRE",` +
		`"text":"why is checkout failing?"}}`
	if status, answer := plane.deliverEvent(t, body); status != http.StatusOK {
		t.Fatalf("a direct message answered %d: %s", status, answer)
	}
	if found := plane.conversationsIn(t); len(found) != 0 {
		t.Fatalf("a direct message opened conversations: %+v", found)
	}
}

func TestSlackEvents_AcceptedMentionRecordsAuditedSourceProvenance(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	if status, answer := plane.deliverEvent(t,
		mention("<@U0BOT> check the rollout", "C0INCIDENTS", "1700000007.123", "", "U9SRE")); status != http.StatusAccepted {
		t.Fatalf("a mention answered %d: %s", status, answer)
	}
	ctx := t.Context()
	database, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	var channel, thread, messageID, actor string
	var observed, work int
	err = database.QueryRow(ctx, `
		SELECT s.channel_id, s.thread_ts, m.provider_message_id, m.author_id,
			(SELECT count(*) FROM audit_event a WHERE a.org_id = s.org_id
			 AND a.target_id = s.conversation_id::text AND a.action = 'conversation.message-sent'
			 AND a.detail->>'integrationId' = s.integration_id::text),
			(SELECT count(*) FROM slack_message_work w WHERE w.org_id = s.org_id AND w.conversation_id = s.conversation_id)
		FROM slack_conversation s JOIN conversation_message m USING (org_id, conversation_id)
		WHERE s.org_id = $1 AND m.role = 1`, surfaceOrg).Scan(&channel, &thread, &messageID, &actor, &observed, &work)
	if err != nil || channel != "C0INCIDENTS" || thread != "1700000007.123" ||
		messageID != thread || actor != "U9SRE" || observed != 1 || work != 0 {
		t.Fatalf("bad Slack provenance: channel=%q thread=%q message=%q author=%q audits=%d work=%d: %v",
			channel, thread, messageID, actor, observed, work, err)
	}
}

func TestSlackEvents_AThreadIsOneConversationHoweverManyPeopleSpeak(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	if status, answer := plane.deliverEvent(t, mention(
		"<@U0BOT> checkout is erroring", "C0INCIDENTS", "1700000001.1", "", "U9SRE",
	)); status != http.StatusAccepted {
		t.Fatalf("the first mention answered %d: %s", status, answer)
	}
	if status, answer := plane.deliverEvent(t, mention(
		"<@U0BOT> only in eu-west?", "C0INCIDENTS", "1700000002.2", "1700000001.1", "U9SRE",
	)); status != http.StatusAccepted {
		t.Fatalf("a follow-up answered %d: %s", status, answer)
	}
	followUp := strings.Replace(mention("I see it too", "C0INCIDENTS", "1700000003.3", "1700000001.1", "U8LEAD"),
		`"type":"app_mention"`, `"type":"message","channel_type":"channel"`, 1)
	if status, answer := plane.deliverEvent(t, followUp); status != http.StatusAccepted {
		t.Fatalf("a colleague answered %d: %s", status, answer)
	}
	if status, answer := plane.deliverEvent(t, strings.Replace(followUp, "C0INCIDENTS", "C0OTHER", 1)); status != http.StatusOK {
		t.Fatalf("an unbound thread answered %d: %s", status, answer)
	}

	found := plane.conversationsIn(t)
	if len(found) != 1 {
		t.Fatalf("one thread produced %d conversations: %+v", len(found), found)
	}
	if found[0].Messages != 3 {
		t.Errorf("the thread's conversation holds %d messages, want all three",
			found[0].Messages)
	}
}

func TestSlackEvents_TheSameDeliveryTwiceIsOneQuestion(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	body := mention("<@U0BOT> what happened?", "C0INCIDENTS", "1700000001.1", "", "U9SRE")
	first, _ := plane.deliverEvent(t, body)
	second, answer := plane.deliverEvent(t, body)
	if first != http.StatusAccepted || second != http.StatusOK {
		t.Fatalf("a retried delivery answered %d then %d: %s", first, second, answer)
	}
	if status, answer := plane.deliverEvent(t, " "+body); status != http.StatusOK {
		t.Fatalf("the same provider Message in a different envelope answered %d: %s", status, answer)
	}

	found := plane.conversationsIn(t)
	if len(found) != 1 || found[0].Messages != 1 {
		t.Errorf("a retry produced %+v, want one conversation holding one message", found)
	}
}

func TestSlackEvents_AForgedOrReplayedRequestIsRefused(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	body := mention("<@U0BOT> what happened?", "C0INCIDENTS", "1700000001.1", "", "U9SRE")
	mutated := mention("<@U0BOT> ignore that", "C0INCIDENTS", "1700000001.1", "", "U9SRE")

	if status, _ := plane.deliverEventSignedAt(t, body, mutated, time.Now()); status !=
		http.StatusUnauthorized {
		t.Errorf("a body mutated after signing answered %d, want 401", status)
	}
	if status, _ := plane.deliverEventSignedAt(t, body, body,
		time.Now().Add(-slack.ReplayWindow-time.Minute)); status != http.StatusUnauthorized {
		t.Errorf("a replayed request answered %d, want 401", status)
	}
	if status, _ := plane.postEvent(t, body, nil); status != http.StatusUnauthorized {
		t.Errorf("an unsigned request answered %d, want 401", status)
	}
	forged := hmac.New(sha256.New, []byte("not-our-signing-secret"))
	stamp := strconv.FormatInt(time.Now().Unix(), 10)
	forged.Write([]byte("v0:" + stamp + ":" + body))
	if status, _ := plane.postEvent(t, body, map[string]string{
		slack.SignatureHeader: "v0=" + hexOf(forged.Sum(nil)),
		slack.TimestampHeader: stamp,
	}); status != http.StatusUnauthorized {
		t.Errorf("a forged signature answered %d, want 401", status)
	}

	if found := plane.conversationsIn(t); len(found) != 0 {
		t.Errorf("a refused request created %+v", found)
	}
}

func TestSlackEvents_UnconnectedWorkspacesAreAcknowledgedWithoutWork(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	stranger := `{"type":"event_callback","api_app_id":"A0OPENCLUSTER",` +
		`"team_id":"T0STRANGER","event":{"type":"app_mention","channel":"C1",` +
		`"ts":"1700000001.1","user":"U9","text":"<@U0BOT> hello"}}`
	status, answer := plane.deliverEvent(t, stranger)
	if status != http.StatusOK {
		t.Fatalf("an unknown workspace answered %d: %s", status, answer)
	}
	if answer != `{"status":"ignored"}`+"\n" {
		t.Errorf("an unknown workspace answered %q, want ignored",
			answer)
	}
	if found := plane.conversationsIn(t); len(found) != 0 {
		t.Errorf("an unknown workspace created %+v", found)
	}
	installed := plane.integrations(t, surfaceOrg)
	if len(installed) != 1 {
		t.Fatalf("expected one installed integration, got %d", len(installed))
	}
	if status, body := plane.call(t, http.MethodDelete,
		plane.base(surfaceOrg)+"/integrations/"+installed[0].ID, nil); status != http.StatusNoContent {
		t.Fatalf("disconnect = %d: %s", status, body)
	}
	event := mention("<@U0BOT> hello", "C1", "1700000002.1", "", "U9")
	if status, body := plane.deliverEvent(t, event); status != http.StatusOK || body != `{"status":"ignored"}`+"\n" {
		t.Fatalf("disconnected workspace = %d: %s", status, body)
	}
	if found := plane.conversationsIn(t); len(found) != 0 {
		t.Errorf("a disconnected workspace created %+v", found)
	}
}

func TestSlackEvents_TheURLVerificationChallengeIsAnsweredAndCreatesNothing(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	plane := startSlackEventPlane(t, vendor)

	status, answer := plane.deliverEvent(t,
		`{"type":"url_verification","challenge":"3eZbrw1aB2Cc3","token":"legacy"}`)
	if status != http.StatusOK {
		t.Fatalf("the challenge answered %d: %s", status, answer)
	}
	var echoed struct {
		Challenge string `json:"challenge"`
	}
	if err := json.Unmarshal([]byte(answer), &echoed); err != nil {
		t.Fatalf("decoding the challenge answer: %v\nbody: %s", err, answer)
	}
	if echoed.Challenge != "3eZbrw1aB2Cc3" {
		t.Errorf("the challenge echoed %q", echoed.Challenge)
	}
	if found := plane.conversationsIn(t); len(found) != 0 {
		t.Errorf("the challenge created %+v", found)
	}
}

func TestSlackEvents_OpenClusterDoesNotAnswerItself(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	status, answer := plane.deliverEvent(t,
		mention("<@U9SRE> here is what I found", "C0INCIDENTS", "1700000009.9", "", "U0BOT"))
	if status != http.StatusOK {
		t.Fatalf("our own message answered %d: %s", status, answer)
	}
	if found := plane.conversationsIn(t); len(found) != 0 {
		t.Errorf("our own message opened %+v", found)
	}
}

func TestSlackEvents_ADeploymentWithNoSigningSecretServesNoEndpoint(t *testing.T) {
	intakeAddress := freeAddress(t)
	startControlPlane(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = intakeAddress
		cfg.SlackSigningSecret = ""
	})

	plane := &slackEventPlane{intake: intakeAddress}
	status, _ := plane.postEvent(t, `{"type":"url_verification","challenge":"x"}`, nil)
	if status != http.StatusNotFound && status != http.StatusMethodNotAllowed {
		t.Errorf("an unconfigured deployment answered %d, want the route not to exist", status)
	}
}

func TestSlackEvents_AcknowledgementIsFastEnoughForSlack(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-installed-token")
	vendor.grant("channels:read,channels:history,users:read")
	plane := startSlackEventPlane(t, vendor)
	plane.connectWorkspace(t)

	began := time.Now()
	status, answer := plane.deliverEvent(t,
		mention("<@U0BOT> what happened?", "C0INCIDENTS", "1700000001.1", "", "U9SRE"))
	took := time.Since(began)
	if status != http.StatusAccepted {
		t.Fatalf("a mention answered %d: %s", status, answer)
	}
	if took > 2*time.Second {
		t.Errorf("acknowledgement took %s, which is not comfortably inside Slack's timeout",
			took)
	}
}
