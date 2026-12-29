package controlplane

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestProjectSharingPreservesConversationAccess(t *testing.T) {
	p := startIdentityPlane(t)
	admin := bootstrapIdentityAdmin(t, p, "admin@example.test", "Admin", "initial administrator password")
	owner := workspaceMember(t, p, admin, "editor", "owner@example.test")
	editor := workspaceMember(t, p, admin, "editor", "editor@example.test")
	viewer := workspaceMember(t, p, admin, "viewer", "viewer@example.test")
	call := func(token, method, path string, body any, status int) answer {
		t.Helper()
		got := p.call(t, method, p.base(identityOrg)+path, body, asSession(token))
		if got.status != status || status == 204 && got.body != "" {
			t.Fatalf("%s %s = %d, want %d: %s", method, path, got.status, status, got.body)
		}
		return got
	}
	create := func(token, path string, body any) string {
		t.Helper()
		var resource struct{ ID string }
		decodeAnswer(t, call(token, http.MethodPost, path, body, 201), &resource)
		if resource.ID == "" {
			t.Fatal("missing resource ID")
		}
		return resource.ID
	}
	id := create(owner, "/projects", map[string]string{"name": "Payments"})
	path := "/projects/" + id
	call(owner, "PATCH", path, map[string]string{"description": "Service alerts"}, 204)
	if got := call(owner, "GET", "/projects?limit=1", nil, 200); !strings.Contains(got.body, "Service alerts") {
		t.Fatal(got.body)
	}
	other := create(editor, "/projects", map[string]string{"name": "Other"})
	chat := create(owner, "/conversations", map[string]string{"title": "Checkout", "projectId": id})
	item := "/conversations/" + chat
	call(editor, "GET", path, nil, 404)
	call(editor, "GET", "/conversations?projectId="+id, nil, 404)
	for _, url := range []string{item, "/conversations?search=Checkout"} {
		r := call(editor, "GET", url, nil, 200)
		if strings.Contains(r.body, id) || !strings.Contains(r.body, "Checkout") {
			t.Fatalf("hidden assignment: %s", r.body)
		}
	}
	move := map[string]any{"projectId": other}
	call(editor, "PATCH", item, map[string]string{"title": "Forbidden", "projectId": other}, 404)
	if got := call(owner, "GET", item, nil, 200); !strings.Contains(got.body, "Checkout") || !strings.Contains(got.body, id) {
		t.Fatal(got.body)
	}
	call(owner, "PATCH", item, move, 404)
	call(editor, "GET", path+"/eligible-members?search=editor", nil, 404)
	candidates := call(owner, "GET", path+"/eligible-members?search=editor", nil, 200)
	member := readSession(t, p, editor).User.ID
	if !strings.Contains(candidates.body, member) || strings.Contains(candidates.body, "@example.test") {
		t.Fatalf("candidates: %s", candidates.body)
	}
	share := path + "/members/"
	call(owner, "PUT", share+member, nil, 204)
	call(owner, "PUT", share+readSession(t, p, viewer).User.ID, nil, 204)
	call(viewer, "GET", path+"/members", nil, 200)
	call(viewer, "PATCH", item, move, 403)
	call(editor, "DELETE", path, nil, 404)
	if !strings.Contains(call(editor, "GET", "/conversations?projectId="+id, nil, 200).body, chat) {
		t.Fatal("shared Chat missing")
	}
	call(editor, "PATCH", item, move, 204)
	call(editor, "PATCH", item, map[string]any{"projectId": nil}, 204)
	call(editor, "PATCH", item, map[string]string{"projectId": id}, 204)
	call(owner, "DELETE", share+member, nil, 204)
	call(owner, "DELETE", share+member, nil, 204)
	call(editor, "GET", path, nil, 404)
	call(editor, "PATCH", item, map[string]any{"projectId": nil}, 404)
	ownerPath := "/members/" + readSession(t, p, owner).User.ID
	call(admin, "PATCH", ownerPath, map[string]string{"role": "viewer"}, 204)
	call(owner, "DELETE", path, nil, 403)
	call(admin, "DELETE", ownerPath, nil, 204)
	call(admin, "DELETE", path, nil, 204)
	if r := call(viewer, "GET", item, nil, 200); strings.Contains(r.body, "projectId") || !strings.Contains(r.body, "Checkout") {
		t.Fatalf("detached Chat = %s", r.body)
	}
}

func TestProjectInstructionsFollowTheAcceptedAuthor(t *testing.T) {
	prompts := make(chan string, 6)
	p, _ := agentPlane(t, recoveryFixtureModel(t, func(w http.ResponseWriter, r *http.Request) {
		request, ok := readRecoveryProviderRequest(t, w, r)
		if !ok {
			return
		}
		encoded, err := json.Marshal(request.Messages)
		if err != nil {
			t.Error(err)
			return
		}
		prompts <- string(encoded)
		writeRecoveryText(w, "Reviewed.")
	}))
	base := p.base(surfaceOrg)
	users := &identityPlane{api: p.api}
	member := workspaceMember(t, users, p.sessionCookie, "editor", "member@example.test")
	memberID := readSession(t, users, member).User.ID
	other := *p
	other.controlPlane = &controlPlane{sessionCookie: member}
	status, body := p.call(t, http.MethodPost, base+"/projects", map[string]string{"name": "Payments", "instructions": "Only-project-UTC"})
	if status != 201 {
		t.Fatalf("create Project = %d: %s", status, body)
	}
	var project struct{ ID string }
	decodeInto(t, body, &project)
	path := base + "/projects/" + project.ID
	status, body = p.call(t, http.MethodPost, base+"/conversations", map[string]string{"title": "Checkout", "projectId": project.ID})
	if status != 201 {
		t.Fatal(body)
	}
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	messages := "/conversations/" + chat.ID + "/messages"
	turn := func(author *integrationPlane, n, want int) {
		t.Helper()
		status, body := author.call(t, http.MethodPost, base+messages, map[string]string{"clientMessageId": uuid.NewString(), "text": "Check checkout"})
		if status != 202 {
			t.Fatal(body)
		}
		awaitChatMessages(t, p, messages, 2*n)
		select {
		case request := <-prompts:
			if strings.Count(request, "Only-project-UTC") != want {
				t.Fatalf("turn %d received wrong Project context", n)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no reply request")
		}
	}
	turn(p, 1, 1)
	turn(&other, 2, 0)
	share := path + "/members/" + memberID
	if code, body := p.call(t, http.MethodPut, share, nil); code != 204 {
		t.Fatal(body)
	}
	turn(&other, 3, 1)
	if code, body := p.call(t, http.MethodDelete, share, nil); code != 204 {
		t.Fatal(body)
	}
	turn(&other, 4, 0)
	if code, body := p.call(t, http.MethodPatch, path, map[string]string{"instructions": ""}); code != 204 {
		t.Fatal(body)
	}
	turn(p, 5, 0)
}
