package controlplane

import (
	"net/http"
	"testing"
)

func workspaceMember(t *testing.T, plane *identityPlane, admin, role, email string) string {
	t.Helper()
	base := plane.base(identityOrg)
	user := map[string]string{"email": email, "password": "test account password", "role": role, "displayName": role}
	created := plane.call(t, http.MethodPost, base+"/local-users", user, asSession(admin))
	if created.status != http.StatusCreated {
		t.Fatalf("creating %s = %d: %s", role, created.status, created.body)
	}
	signed := plane.call(t, http.MethodPost, base+"/auth/local/sign-in", map[string]string{"email": email, "password": user["password"]})
	return sessionCookie(t, signed)
}

func TestConversationPreferencesArePersonal(t *testing.T) {
	p := startIdentityPlane(t)
	admin := bootstrapIdentityAdmin(t, p, "admin@example.test", "Admin", "initial administrator password")
	viewer := workspaceMember(t, p, admin, "viewer", "viewer@example.test")
	base := p.base(identityOrg) + "/conversations"
	created := p.call(t, http.MethodPost, base, map[string]string{"title": "Checkout"}, asSession(admin))
	var chat struct{ ID, LastActivityAt string }
	decodeAnswer(t, created, &chat)
	path := base + "/" + chat.ID
	set := func(key string, value bool) {
		t.Helper()
		r := p.call(t, http.MethodPatch, path+"/preferences", map[string]bool{key: value}, asSession(viewer))
		if r.status != 204 || r.body != "" {
			t.Fatalf("setting %s = %d: %s", key, r.status, r.body)
		}
	}
	type row struct {
		ID, LastActivityAt string
		Pinned, Archived   bool
	}
	check := func(token, query string, count int, pinned, archived bool) {
		t.Helper()
		r := p.call(t, http.MethodGet, base+query, nil, asSession(token))
		var page struct{ Items []row }
		decodeAnswer(t, r, &page)
		if r.status != 200 || len(page.Items) != count || count > 0 && page.Items[0] != (row{chat.ID, chat.LastActivityAt, pinned, archived}) {
			t.Fatalf("%s = %d: %s", query, r.status, r.body)
		}
	}
	set("pinned", true)
	set("archived", true)
	check(viewer, "", 0, false, false)
	check(viewer, "?archived=true", 1, true, true)
	check(admin, "", 1, false, false)
	set("archived", false)
	check(viewer, "?pinned=true&search=CHECK", 1, true, false)
	check(viewer, "?pinned=false", 0, false, false)
	var detail row
	decodeAnswer(t, p.call(t, http.MethodGet, path, nil, asSession(viewer)), &detail)
	if !detail.Pinned || detail.Archived {
		t.Fatalf("restored Chat = %+v", detail)
	}
	set("pinned", false)
	check(viewer, "", 1, false, false)
}
