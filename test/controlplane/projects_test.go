package controlplane

import (
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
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
	call(owner, "PATCH", path, map[string]string{"name": "Checkout alerts", "description": "Service alerts"}, 204)
	if got := call(owner, "GET", "/projects?limit=1", nil, 200); !strings.Contains(got.body, "Service alerts") || !strings.Contains(got.body, "Checkout alerts") {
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
	var matches struct{ Next string }
	decodeAnswer(t, call(owner, "GET", path+"/eligible-members?search=e&limit=1", nil, 200), &matches)
	if matches.Next == "" {
		t.Fatal("missing teammate search cursor")
	}
	call(owner, "GET", path+"/eligible-members?search=e&cursor="+matches.Next, nil, 200)
	call(owner, "GET", path+"/eligible-members?search=editor&cursor="+matches.Next, nil, 400)
	if got := call(owner, "GET", path+"/eligible-members", nil, 400); !strings.Contains(got.body, "user ID") {
		t.Fatal(got.body)
	}
	share := path + "/members/"
	conn, err := pgx.Connect(t.Context(), p.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	hidden, disabled, unnamed := uuid.New(), uuid.New(), uuid.New()
	foreign := uuid.New()
	if _, err := conn.Exec(t.Context(), `INSERT INTO organization(org_id,display_name) VALUES($1,'Other')`, foreign); err != nil {
		t.Fatal(err)
	}
	for _, user := range []uuid.UUID{hidden, disabled, unnamed} {
		org := uuid.MustParse(identityOrg)
		if user == hidden {
			org = foreign
		}
		if _, err := conn.Exec(t.Context(), `WITH person AS (
 INSERT INTO app_user(user_id,issuer,subject,email,display_name,disabled_at)
 VALUES($1,'project-test',$2,$3,'',CASE WHEN $4::boolean THEN now() END) RETURNING user_id)
 INSERT INTO organization_membership(org_id,user_id,role) SELECT $5,user_id,'editor' FROM person`, user, user.String(), user.String()+"@example.test", user == disabled, org); err != nil {
			t.Fatal(err)
		}
	}
	for _, user := range []uuid.UUID{hidden, disabled} {
		if got := call(owner, "GET", path+"/eligible-members?search="+user.String(), nil, 200); strings.Contains(got.body, user.String()) {
			t.Fatalf("eligible member search returned excluded user %s", user)
		}
		call(owner, "PUT", share+user.String(), nil, 404)
	}
	if got := call(owner, "GET", path+"/eligible-members?search="+unnamed.String(), nil, 200); !strings.Contains(got.body, unnamed.String()) {
		t.Fatal("could not find teammate without a display name")
	}

	call(owner, "PUT", share+member, nil, 204)
	call(owner, "PUT", share+readSession(t, p, viewer).User.ID, nil, 204)
	call(viewer, "GET", path+"/members", nil, 200)
	call(viewer, "PATCH", item, move, 403)
	call(editor, "DELETE", path, nil, 404)
	if !strings.Contains(call(editor, "GET", "/conversations?projectId="+id, nil, 200).body, chat) {
		t.Fatal("shared Chat missing")
	}
	call(editor, "PATCH", item, move, 204)
	if got := call(editor, "GET", item, nil, 200); !strings.Contains(got.body, other) {
		t.Fatal("Chat did not move to the destination Project")
	}
	call(editor, "PATCH", item, map[string]any{"projectId": nil}, 204)
	if got := call(editor, "GET", item, nil, 200); strings.Contains(got.body, "projectId") {
		t.Fatal("Chat still has a Project after removal")
	}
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

func TestProjectPinsArePersonal(t *testing.T) {
	p := startIdentityPlane(t)
	admin := bootstrapIdentityAdmin(t, p, "admin@example.test", "Admin", "initial administrator password")
	viewer := workspaceMember(t, p, admin, "viewer", "viewer@example.test")
	base := p.base(identityOrg) + "/projects"
	call := func(token, method, path string, body any, status int) answer {
		t.Helper()
		got := p.call(t, method, base+path, body, asSession(token))
		if got.status != status || status == 204 && got.body != "" {
			t.Fatalf("%s %s = %d, want %d: %s", method, path, got.status, status, got.body)
		}
		return got
	}
	var first, second struct{ ID string }
	decodeAnswer(t, call(admin, "POST", "", map[string]string{"name": "Payments"}, 201), &first)
	decodeAnswer(t, call(admin, "POST", "", map[string]string{"name": "Checkout"}, 201), &second)
	path := "/" + first.ID
	share := path + "/members/" + readSession(t, p, viewer).User.ID
	pin := map[string]bool{"pinned": true}
	unpin := map[string]bool{"pinned": false}
	call(viewer, "PATCH", path+"/preferences", pin, 404)
	call(admin, "PUT", share, nil, 204)
	call(viewer, "PATCH", path+"/preferences", map[string]any{}, 400)
	call(viewer, "PATCH", path+"/preferences", map[string]any{"pinned": nil}, 400)
	call(viewer, "PATCH", path+"/preferences", map[string]bool{"pinned": true, "archived": true}, 400)
	for range 2 {
		call(viewer, "PATCH", path+"/preferences", pin, 204)
	}
	if detail := call(viewer, "GET", path, nil, 200); !strings.Contains(detail.body, `"pinned":true`) {
		t.Fatal(detail.body)
	}
	if detail := call(admin, "GET", path, nil, 200); !strings.Contains(detail.body, `"pinned":false`) {
		t.Fatal(detail.body)
	}

	type row struct {
		ID     string
		Pinned bool
	}
	var page struct {
		Items []row
		Next  string
	}
	decodeAnswer(t, call(viewer, "GET", "?pinned=true", nil, 200), &page)
	if len(page.Items) != 1 || page.Items[0] != (row{first.ID, true}) {
		t.Fatalf("viewer pins = %+v", page)
	}
	call(admin, "DELETE", share, nil, 204)
	decodeAnswer(t, call(viewer, "GET", "?pinned=true", nil, 200), &page)
	if len(page.Items) != 0 {
		t.Fatal("revoked Project stayed visible")
	}
	call(viewer, "GET", path, nil, 404)
	call(viewer, "PATCH", path+"/preferences", pin, 404)

	call(admin, "PATCH", path+"/preferences", pin, 204)
	call(admin, "PATCH", "/"+second.ID+"/preferences", pin, 204)
	call(admin, "GET", "?pinned=yes", nil, 400)
	decodeAnswer(t, call(admin, "GET", "?pinned=true&limit=1", nil, 200), &page)
	if len(page.Items) != 1 || page.Items[0] != (row{second.ID, true}) || page.Next == "" {
		t.Fatalf("first page = %+v", page)
	}
	call(admin, "GET", "?pinned=false&cursor="+page.Next, nil, 400)
	call(viewer, "GET", "?pinned=true&cursor="+page.Next, nil, 400)
	decodeAnswer(t, call(admin, "GET", "?pinned=true&cursor="+page.Next, nil, 200), &page)
	if len(page.Items) != 1 || page.Items[0] != (row{first.ID, true}) {
		t.Fatalf("second page = %+v", page)
	}
	for range 2 {
		call(admin, "PATCH", path+"/preferences", unpin, 204)
	}
	decodeAnswer(t, call(admin, "GET", "?pinned=false", nil, 200), &page)
	if len(page.Items) != 1 || page.Items[0] != (row{first.ID, false}) {
		t.Fatalf("unpinned = %+v", page)
	}
	call(admin, "DELETE", path, nil, 204)
	call(admin, "DELETE", "/"+second.ID, nil, 204)
	conn, err := pgx.Connect(t.Context(), p.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	var count int
	if err = conn.QueryRow(t.Context(), `SELECT count(*) FROM project_preference WHERE org_id=$1`, identityOrg).Scan(&count); err != nil || count != 0 {
		t.Fatalf("remaining preferences = %d, %v", count, err)
	}
}
