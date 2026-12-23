package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

func TestWebConversationExposesTrustedSourceAndUserAttribution(t *testing.T) {
	address := freeAddress(t)
	running := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = address
		cfg.ModelProvider, cfg.ModelName, cfg.ModelAPIKey = "openrouter", "z-ai/glm-4.7", "scripted-model-key"
	}, app.Options{Model: concludingModel{}})
	plane := &integrationPlane{controlPlane: running, api: address, intake: address}

	status, body := plane.call(t, http.MethodPost,
		plane.base(surfaceOrg)+"/conversations",
		map[string]any{"title": "trusted attribution"})
	if status != http.StatusCreated {
		t.Fatalf("opening Conversation = %d: %s", status, body)
	}
	var opened map[string]json.RawMessage
	decodeInto(t, body, &opened)
	var id string
	if err := json.Unmarshal(opened["id"], &id); err != nil {
		t.Fatal(err)
	}
	if string(opened["source"]) != `"web"` {
		t.Errorf("source = %s, want web", opened["source"])
	}
	if _, present := opened["surface"]; present {
		t.Errorf("retired surface was exposed: %s", body)
	}
	path := plane.base(surfaceOrg) + "/conversations/" + id + "/messages"
	submission := map[string]any{"clientMessageId": uuid.NewString(), "text": "what changed?"}
	status, body = plane.call(t, http.MethodPost, path, submission)
	if status != http.StatusAccepted {
		t.Fatalf("admitting Message = %d: %s", status, body)
	}
	schema := serializedSchema(t, "MessageAccepted")
	readAck := func(body string) map[string]any {
		t.Helper()
		var ack map[string]any
		decodeInto(t, body, &ack)
		if err := schema.Validate(ack); err != nil {
			t.Fatal(err)
		}
		if want := "/api/v1/conversations/" + id + "/executions/" + ack["executionId"].(string) + "/events"; ack["eventsUrl"] != want {
			t.Fatalf("eventsUrl = %v, want %s", ack["eventsUrl"], want)
		}
		return ack
	}
	accepted := readAck(body)
	status, retry := plane.call(t, http.MethodPost, path, submission)
	repeated := readAck(retry)
	if status != http.StatusAccepted || repeated["executionId"] != accepted["executionId"] || repeated["sequence"] != accepted["sequence"] {
		t.Fatalf("Message retry = %d: %s", status, retry)
	}
	submission["text"] = "different question"
	if status, body := plane.call(t, http.MethodPost, path, submission); status != http.StatusConflict {
		t.Fatalf("Message conflict = %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodGet, path, nil)
	var history struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	decodeInto(t, body, &history)
	if status != http.StatusOK || len(history.Items) == 0 {
		t.Fatalf("reading Message history = %d: %s", status, body)
	}
	message := history.Items[0]
	if string(message["role"]) != `"user"` {
		t.Errorf("role = %s, want user", message["role"])
	}
	for _, retired := range []string{"actorKind", "actorId", "actorDisplay"} {
		if _, present := message[retired]; present {
			t.Errorf("retired %s was exposed: %s", retired, body)
		}
	}
	authorID, hasAuthorID := message["authorId"]
	authorName, hasAuthorName := message["authorName"]
	if !hasAuthorID || !hasAuthorName || string(authorID) == `""` || string(authorName) == `""` {
		t.Errorf("trusted attribution was not retained: %s", body)
	}
	if _, present := opened["state"]; present {
		t.Errorf("unsupported Conversation state was exposed: %s", body)
	}

	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/conversations", nil)
	if status != http.StatusOK {
		t.Fatalf("listing Conversations = %d: %s", status, body)
	}
	var listed struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	decodeInto(t, body, &listed)
	if len(listed.Items) != 1 || string(listed.Items[0]["source"]) != `"web"` {
		t.Fatalf("listed Conversation identity = %s", body)
	}
	if _, present := listed.Items[0]["state"]; present {
		t.Errorf("listed Conversation exposed unsupported state: %s", body)
	}
	if status, body = plane.call(t, http.MethodGet,
		plane.base(surfaceOrg)+"/conversations?state=open", nil); status != http.StatusBadRequest {
		t.Errorf("retired state filter = %d, want 400: %s", status, body)
	}

	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/conversations/"+id, nil)
	if status != http.StatusOK {
		t.Fatalf("reading Conversation = %d: %s", status, body)
	}
	var detail struct {
		Source string `json:"source"`
	}
	decodeInto(t, body, &detail)
	if detail.Source != "web" || strings.Contains(body, `"messages"`) {
		t.Fatalf("Conversation detail identity = %s", body)
	}
	status, body = plane.call(t, http.MethodGet, path, nil)
	decodeInto(t, body, &listed)
	if status != http.StatusOK || len(listed.Items) == 0 || string(listed.Items[0]["role"]) != `"user"` {
		t.Fatalf("Conversation Message history = %d: %s", status, body)
	}
	if status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations", nil); status != http.StatusOK || !strings.Contains(body, `"items":[]`) {
		t.Fatalf("ordinary Chat created an Investigation = %d: %s", status, body)
	}
}

func TestConversationAIAdmissionRequiresAnAgentBeforeDurableMutation(t *testing.T) {
	apiAddress := freeAddress(t)
	var dsn string
	controlPlane := startControlPlane(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = apiAddress
		dsn = cfg.DatabaseDSN
	})
	plane := &integrationPlane{controlPlane: controlPlane, api: apiAddress}

	status, body := plane.call(t, http.MethodPost,
		plane.base(surfaceOrg)+"/conversations",
		map[string]any{"subject": "unavailable execution", "message": "what happened?"})
	if status != http.StatusBadRequest {
		t.Fatalf("opening Conversation with an initial Message = %d: %s", status, body)
	}

	database, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	var conversations, messages, investigations, successAudits int
	err = database.QueryRow(context.Background(), `SELECT
		(SELECT count(*) FROM conversation WHERE org_id = $1),
		(SELECT count(*) FROM conversation_message WHERE org_id = $1),
		(SELECT count(*) FROM investigation WHERE org_id = $1),
		(SELECT count(*) FROM audit_event
		  WHERE org_id = $1 AND action IN ('conversation.opened', 'conversation.message-sent'))`,
		surfaceOrg).Scan(&conversations, &messages, &investigations, &successAudits)
	if err != nil {
		t.Fatal(err)
	}
	if conversations != 0 || messages != 0 || investigations != 0 || successAudits != 0 {
		t.Fatalf("refused initial Message persisted Conversations=%d Messages=%d Investigations=%d success audits=%d",
			conversations, messages, investigations, successAudits)
	}

	base := plane.base(surfaceOrg) + "/conversations"

	status, body = plane.call(t, http.MethodPost, base,
		map[string]any{})
	if status != http.StatusCreated {
		t.Fatalf("opening empty Conversation without an Agent = %d: %s", status, body)
	}
	var opened struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	}
	if err := json.Unmarshal([]byte(body), &opened); err != nil || opened.ID == "" {
		t.Fatalf("decoding opened Conversation: %v: %s", err, body)
	}
	if opened.Title != "" {
		t.Fatalf("empty Conversation has title %q", opened.Title)
	}
	for _, path := range []string{base, base + "/" + opened.ID, base + "/" + opened.ID + "/messages"} {
		if status, body = plane.call(t, http.MethodGet, path, nil); status != http.StatusOK {
			t.Fatalf("reading retained Conversation at %s = %d: %s", path, status, body)
		}
	}
	var beforeActivity time.Time
	var beforeMessages, beforeInvestigations, beforeAudits int
	err = database.QueryRow(context.Background(), `SELECT c.last_activity_at,
		(SELECT count(*) FROM conversation_message WHERE org_id = c.org_id AND conversation_id = c.conversation_id),
		(SELECT count(*) FROM investigation WHERE org_id = c.org_id AND conversation_id = c.conversation_id),
		(SELECT count(*) FROM audit_event WHERE org_id = c.org_id AND action = 'conversation.message-sent')
		FROM conversation c WHERE c.org_id = $1 AND c.conversation_id = $2`,
		surfaceOrg, opened.ID).Scan(&beforeActivity, &beforeMessages, &beforeInvestigations, &beforeAudits)
	if err != nil {
		t.Fatal(err)
	}
	if beforeMessages != 0 || beforeInvestigations != 0 {
		t.Fatalf("empty Conversation created %d Messages and %d Investigations", beforeMessages, beforeInvestigations)
	}

	status, body = plane.call(t, http.MethodPost, base+"/"+opened.ID+"/messages",
		map[string]any{"clientMessageId": uuid.NewString(), "text": "do not strand this"})
	if status != http.StatusServiceUnavailable ||
		!strings.Contains(body, "no model provider configured") {
		t.Fatalf("following up without an Agent = %d: %s", status, body)
	}

	var afterActivity time.Time
	var afterMessages, afterInvestigations, afterAudits int
	err = database.QueryRow(context.Background(), `SELECT c.last_activity_at,
		(SELECT count(*) FROM conversation_message WHERE org_id = c.org_id AND conversation_id = c.conversation_id),
		(SELECT count(*) FROM investigation WHERE org_id = c.org_id AND conversation_id = c.conversation_id),
		(SELECT count(*) FROM audit_event WHERE org_id = c.org_id AND action = 'conversation.message-sent')
		FROM conversation c WHERE c.org_id = $1 AND c.conversation_id = $2`,
		surfaceOrg, opened.ID).Scan(&afterActivity, &afterMessages, &afterInvestigations, &afterAudits)
	if err != nil {
		t.Fatal(err)
	}
	if !afterActivity.Equal(beforeActivity) || afterMessages != beforeMessages ||
		afterInvestigations != beforeInvestigations || afterAudits != beforeAudits {
		t.Fatalf("refused follow-up changed activity=%v Messages=%d Investigations=%d audits=%d; before activity=%v Messages=%d Investigations=%d audits=%d",
			afterActivity, afterMessages, afterInvestigations, afterAudits,
			beforeActivity, beforeMessages, beforeInvestigations, beforeAudits)
	}
}
