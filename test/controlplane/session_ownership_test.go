package controlplane

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
)

func TestLogoutDeletesTheCurrentSessionAndClearsCookie(t *testing.T) {
	plane := startIdentityPlane(t)
	base := "http://" + plane.api + "/api/v1"
	created := plane.call(t, http.MethodPost, base+"/auth/local/bootstrap", map[string]any{
		"organizationName": "Operations",
		"email":            "admin@example.test", "displayName": "Admin",
		"password": "initial administrator password",
	})
	if created.status != http.StatusCreated {
		t.Fatalf("bootstrap = %d: %s", created.status, created.body)
	}
	cookie := sessionCookie(t, created)
	ended := plane.call(t, http.MethodDelete, base+"/session", nil, asSession(cookie))
	if ended.status != http.StatusNoContent || ended.body != "" {
		t.Fatalf("logout = %d: %s", ended.status, ended.body)
	}
	assertSessionCookieCleared(t, ended)
	stale := plane.call(t, http.MethodGet, base+"/session", nil, asSession(cookie))
	if stale.status != http.StatusUnauthorized {
		t.Fatalf("logged-out session = %d: %s", stale.status, stale.body)
	}
	for _, credential := range []string{cookie, ""} {
		repeated := plane.call(t, http.MethodDelete, base+"/session", nil, asSession(credential))
		if repeated.status != http.StatusNoContent || repeated.body != "" {
			t.Fatalf("repeated logout = %d: %s", repeated.status, repeated.body)
		}
		assertSessionCookieCleared(t, repeated)
	}
	untrusted := plane.call(t, http.MethodDelete, base+"/session", nil,
		func(request *http.Request) { request.Header.Set("Origin", "https://attacker.example") })
	if untrusted.status != http.StatusForbidden {
		t.Fatalf("cross-origin logout = %d: %s", untrusted.status, untrusted.body)
	}
}

func TestExpiredSessionKeepsSafeReason(t *testing.T) {
	plane := startIdentityPlane(t)
	cookie := bootstrapIdentityAdmin(t, plane, "admin@example.test", "Admin", "initial administrator password")
	connection, err := pgx.Connect(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(context.Background()) }()
	if _, err = connection.Exec(context.Background(), `UPDATE session SET expires_at=now()-interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	response := plane.call(t, http.MethodGet, "http://"+plane.api+"/api/v1/session", nil, asSession(cookie))
	if response.status != http.StatusUnauthorized || !strings.Contains(response.body, `"reason":"session_expired"`) {
		t.Fatalf("expired session = %d: %s", response.status, response.body)
	}
}

func assertSessionCookieCleared(t *testing.T, response answer) {
	t.Helper()
	for _, cookie := range response.cookies {
		if cookie.Name == session.CookieName && cookie.Value == "" && cookie.MaxAge < 0 {
			return
		}
	}
	t.Fatalf("no session deletion cookie: %+v", response.cookies)
}

func TestRefreshExtendsOnlyDueBrowserSessions(t *testing.T) {
	plane := startIdentityPlane(t)
	base := "http://" + plane.api + "/api/v1/session"
	token := bootstrapIdentityAdmin(t, plane, "admin@example.test", "Admin", "initial administrator password")
	refresh := func() answer {
		return plane.call(t, http.MethodPost, base+"/refresh", nil, asSession(token))
	}
	fresh := refresh()
	if fresh.status != http.StatusOK || len(fresh.cookies) != 0 {
		t.Fatalf("early refresh = %d: %s, cookie count %d", fresh.status, fresh.body, len(fresh.cookies))
	}
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(t.Context(), `UPDATE session SET created_at = now()-interval '1 hour', expires_at = now()+interval '11 hours'`); err != nil {
		t.Fatal(err)
	}
	renewed := refresh()
	if renewed.status != http.StatusOK || len(renewed.cookies) != 1 {
		t.Fatalf("due refresh = %d: %s, cookie count %d", renewed.status, renewed.body, len(renewed.cookies))
	}
	var body struct {
		ExpiresAt time.Time `json:"expiresAt"`
	}
	decodeAnswer(t, renewed, &body)
	var stored time.Time
	if err := conn.QueryRow(t.Context(), `SELECT expires_at FROM session`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	cookie := renewed.cookies[0]
	if cookie.Name != session.CookieName || cookie.Value != token || !cookie.Secure || !cookie.HttpOnly ||
		cookie.SameSite != http.SameSiteLaxMode || cookie.Path != "/" || cookie.Domain != "" ||
		!cookie.Expires.Equal(stored) || !body.ExpiresAt.Equal(stored) {
		t.Fatal("renewal did not preserve the secure cookie and committed expiry")
	}
	refused := plane.call(t, http.MethodPost, base+"/refresh", nil, asSession(token), func(r *http.Request) {
		r.Header.Del("Origin")
	})
	if refused.status != http.StatusForbidden || len(refused.cookies) != 0 {
		t.Fatalf("refresh without Origin = %d: %s", refused.status, refused.body)
	}
	plane.call(t, http.MethodDelete, base, nil, asSession(token))
	if stale := refresh(); stale.status != http.StatusUnauthorized || len(stale.cookies) != 0 {
		t.Fatalf("refresh after sign-out = %d: %s", stale.status, stale.body)
	}
}

func TestLogoutPreservesSessionForRetryOnDatabaseFailure(t *testing.T) {
	plane := startIdentityPlane(t)
	cookie := bootstrapIdentityAdmin(t, plane, "admin@example.test", "Admin", "initial administrator password")
	plane.database.closeGate()
	defer plane.database.openGate()
	response := plane.call(t, http.MethodDelete, "http://"+plane.api+"/api/v1/session", nil, asSession(cookie))
	if response.status != http.StatusServiceUnavailable {
		t.Fatalf("logout during outage = %d: %s", response.status, response.body)
	}
	for _, set := range response.cookies {
		if set.Name == session.CookieName && set.MaxAge < 0 {
			t.Fatal("failed logout cleared the cookie before revocation succeeded")
		}
	}
	plane.database.openGate()
	deadline := time.Now().Add(5 * time.Second)
	for {
		response := plane.call(t, http.MethodGet, "http://"+plane.api+"/api/v1/session", nil, asSession(cookie))
		if response.status == http.StatusOK {
			break
		}
		if response.status != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("session after database recovery = %d: %s", response.status, response.body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	retried := plane.call(t, http.MethodDelete, "http://"+plane.api+"/api/v1/session", nil, asSession(cookie))
	if retried.status != http.StatusNoContent || retried.body != "" {
		t.Fatalf("retry logout = %d: %s", retried.status, retried.body)
	}
	assertSessionCookieCleared(t, retried)
	stale := plane.call(t, http.MethodGet, "http://"+plane.api+"/api/v1/session", nil, asSession(cookie))
	if stale.status != http.StatusUnauthorized {
		t.Fatalf("session survived successful retry = %d: %s", stale.status, stale.body)
	}
}
