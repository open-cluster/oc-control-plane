package controlplane

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/migration"
)

func TestSessionHousekeepingRunsWithoutAnOrganization(t *testing.T) {
	plane := startIdentityPlane(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	connection, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(context.Background()) }()
	for deadline := time.Now().Add(5 * time.Second); ; {
		var completed int
		if err := connection.QueryRow(ctx, `SELECT count(DISTINCT kind) FROM river_job
			WHERE kind IN ('session_cleanup', 'audit_retention', 'change_retention') AND state = 'completed'`).Scan(&completed); err != nil {
			t.Fatal(err)
		}
		if completed == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d maintenance jobs ran before bootstrap, want three", completed)
		}
		time.Sleep(20 * time.Millisecond)
	}
	created := plane.call(t, http.MethodPost, "http://"+plane.api+"/api/v1/auth/local/bootstrap",
		map[string]any{"organizationName": "Operations", "email": "admin@example.test", "password": "administrator password"})
	if created.status != http.StatusCreated {
		t.Fatalf("bootstrap: %d: %s", created.status, created.body)
	}
	cookie := sessionCookie(t, created)
	replica := startIdentityPlane(t, func(cfg *config.Config) {
		cfg.DatabaseDSN = plane.dsn
	})
	if _, err := connection.Exec(ctx, `UPDATE session SET expires_at = now() - interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	plane.shutdown()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var sessions, organizations int
		if err := connection.QueryRow(ctx, `SELECT (SELECT count(*) FROM session),
			(SELECT count(*) FROM organization)`).Scan(&sessions, &organizations); err != nil {
			t.Fatal(err)
		}
		if organizations != 1 {
			t.Fatalf("bootstrap Organizations = %d, want one", organizations)
		}
		if sessions == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("startup housekeeping retained %d expired sessions", sessions)
		}
		time.Sleep(20 * time.Millisecond)
	}
	response := replica.call(t, http.MethodGet, "http://"+replica.api+"/api/v1/session", nil, asSession(cookie))
	if response.status != http.StatusUnauthorized {
		t.Fatalf("expired session returned %d", response.status)
	}
}

func TestRiverSchemaCheckDoesNotInstallMissingMigrations(t *testing.T) {
	ctx := t.Context()
	dsn := freshDatabase(t)
	if _, err := migration.Apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	if applied, err := migration.Apply(ctx, dsn); err != nil || len(applied) != 0 {
		t.Fatalf("repeating migrations applied %v: %v", applied, err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := migration.Check(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE river_migration RENAME TO retained_river_migration`); err != nil {
		t.Fatal(err)
	}
	if err := migration.Check(ctx, pool); err == nil || !strings.Contains(err.Error(), "incompatible River schema") {
		t.Fatalf("schema check with missing River migrations = %v", err)
	}
	var installed bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('river_migration') IS NOT NULL`).Scan(&installed); err != nil || installed {
		t.Fatalf("schema check installed the missing ledger = %t: %v", installed, err)
	}
}
