package storage_test

import (
	"context"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
)

func TestOrganizationAuditRetentionUsesOrganizationValue(t *testing.T) {
	ctx := context.Background()
	dsn := postgresDSN(t)
	database := openDatabaseForTest(t, dsn)
	if _, err := migrateTestDatabase(database, ctx); err != nil {
		t.Fatal(err)
	}
	org := organization(t, "org-a")
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	if _, err := connection.Exec(ctx, `INSERT INTO organization(org_id,display_name)
VALUES ($1,'Organization A')`, org); err != nil {
		t.Fatal(err)
	}
	if err := database.SetOrganizationAuditRetention(ctx, ownerOf(t, org), org, 30); err != nil {
		t.Fatal(err)
	}
	retention, err := database.OrganizationAuditRetention(ctx, org)
	if err != nil {
		t.Fatal(err)
	}
	if retention != 30 {
		t.Fatalf("audit retention = %d, want Organization-owned value", retention)
	}
}

var currentMigrations = []string{"0001_initial", "0002_investigation_lifecycle", "0003_chat_steering", "0004_postmortem_generation", "0005_chat_streaming", "0006_attachments", "0007_attachment_recovery", "0008_execution_policy", "0009_observation_size", "0010_chat_presentation", "0011_conversation_preferences", "0012_projects", "0013_project_preferences"}

func TestFreshSchemaUsesCurrentContract(t *testing.T) {
	ctx := context.Background()
	dsn := postgresDSN(t)
	database := openDatabaseForTest(t, dsn)
	readOnly := openDatabaseForTest(t, dsn+"&default_transaction_read_only=on")
	if err := readOnly.CheckSchema(ctx); err == nil || !strings.Contains(err.Error(), "migration ledger is missing") {
		t.Fatalf("pre-migration schema check = %v, want missing ledger", err)
	}
	applied, err := migrateTestDatabase(database, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(applied, currentMigrations) {
		t.Fatalf("fresh migration applied %v, want the current migration history", applied)
	}
	if applied, err := migrateTestDatabase(database, ctx); err != nil || len(applied) != 0 {
		t.Fatalf("repeated migration applied %v: %v", applied, err)
	}
	if err := readOnly.CheckSchema(ctx); err != nil {
		t.Fatalf("read-only schema check after migration: %v", err)
	}
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	wantTables := []string{
		"agent_checkpoint", "agent_execution",
		"alert_event", "app_user", "attachment", "audit_event", "change_event", "change_scope",
		"conversation", "conversation_message", "conversation_preference", "incident", "integration",
		"integration_connect_flow", "integration_installation", "investigation",
		"investigation_tool_run", "local_password", "oidc_sign_in_flow", "organization",
		"organization_membership", "postmortem", "postmortem_generation", "project", "project_member", "project_preference", "relay_bootstrap_token", "relay_job", "relay_registration",
		"river_job", "river_leader", "river_migration", "river_notification", "river_queue",
		"schema_migration", "session", "slack_conversation",
		"slack_reply", "webhook_delivery",
	}
	var tables []string
	if err := connection.QueryRow(ctx, `SELECT array_agg(tablename ORDER BY tablename)
		FROM pg_tables WHERE schemaname = 'public'`).Scan(&tables); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(tables, wantTables) {
		t.Fatalf("fresh tables = %v, want %v", tables, wantTables)
	}

	for _, assertion := range []string{
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_schema='public' AND table_name='agent_execution'
			AND column_name IN ('allowance_seconds', 'max_iterations'))`,
		`SELECT data_type='text' AND is_nullable='YES' AND column_default IS NULL
			FROM information_schema.columns WHERE table_name='investigation_tool_run' AND column_name='observation_text'`,
		`SELECT data_type='boolean' AND is_nullable='NO' AND column_default='false'
			FROM information_schema.columns WHERE table_name='investigation_tool_run' AND column_name='model_clipped'`,
		`SELECT data_type='boolean' AND is_nullable='YES' AND column_default IS NULL
			FROM information_schema.columns WHERE table_name='investigation_tool_run' AND column_name='window_applied'`,
		`SELECT NOT EXISTS (SELECT 1 FROM pg_indexes WHERE tablename='investigation_tool_run' AND indexdef LIKE '%observation_text%')`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['conversation_id','org_id','incident_id','source','title',
			      'created_by','created_at','last_activity_at','custom_title','deleted_at','project_id']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='conversation'`,
		`SELECT data_type = 'text' AND column_default IS NULL
			FROM information_schema.columns WHERE table_schema='public' AND table_name='conversation' AND column_name='source'`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['conversation_id','org_id','sequence','role','author_id','author_name','text',
			      'investigation_id','created_at','provider_message_id','source_reference','window_from','window_until',
			      'client_message_id','steering_execution_id','steering_applied','openui_lang']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='conversation_message'`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_schema='public' AND table_name='conversation_message' AND column_name='actor_kind')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_schema='public' AND table_name='investigation' AND column_name='question')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_name='investigation_tool_run' AND column_name='hypothesis_id')`,
		`SELECT to_regclass('deployment_initialization') IS NULL`,
		`SELECT to_regclass('deployment_sign_in_flow') IS NULL`,
		`SELECT to_regclass('oidc_sign_in_flow') IS NOT NULL`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='integration' AND column_name IN
			('labels','verify_facts','verify_note','disabled_at','created_by','updated_at','credential_fingerprint','webhook_secret_fingerprint'))`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name IN ('oidc_sign_in_flow','integration_connect_flow')
			AND column_name IN ('flow_id','created_at','consumed_at'))`,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='integration' AND column_name='verification_grants' AND data_type='ARRAY')`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['integration_id','org_id','provider','name','configuration','relay_id',
			      'credential_sealed','webhook_secret_digest','verification_status','verified_at',
			      'verification_grants','disconnected','created_at']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='integration'`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['org_id','integration_id','provider','installation_key','provider_actor_id']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='integration_installation'`,
		`SELECT to_regclass('organization_policy') IS NULL`,
		`SELECT to_regclass('integration_type') IS NULL`,
		`SELECT to_regclass('operator_session') IS NULL`,
		`SELECT to_regclass('integration_delivery') IS NULL`,
		`SELECT to_regclass('webhook_work') IS NULL`,
		`SELECT to_regclass('relay_session_conflict_event') IS NULL`,
		`SELECT to_regclass('change_ledger') IS NULL`,
		`SELECT to_regclass('change_ledger_scope') IS NULL`,
		`SELECT to_regclass('session') IS NOT NULL`,
		`SELECT to_regclass('webhook_delivery') IS NOT NULL`,
		`SELECT to_regclass('slack_message_work') IS NULL`,
		`SELECT to_regclass('investigation_event') IS NULL`,
		`SELECT is_nullable = 'NO' FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'slack_reply' AND column_name = 'execution_id'`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'slack_reply' AND column_name = 'investigation_id')`,
		`SELECT to_regclass('conversation_message_assigned_idx') IS NULL`,
		`SELECT to_regclass('webhook_job') IS NULL`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
		 WHERE table_schema = 'public' AND table_name = 'webhook_delivery' AND column_name = 'request_id')`,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='organization' AND column_name='org_id' AND data_type='uuid')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND column_name='org_id' AND data_type<>'uuid')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND column_name='organization_id')`,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='organization' AND column_name='audit_retention_days')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public'
			AND table_name='organization' AND column_name='created_by')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public'
			AND table_name='investigation' AND column_name IN ('created_by','cancelled_by'))`,
		`SELECT data_type='uuid' AND is_nullable='YES' FROM information_schema.columns
			WHERE table_schema='public' AND table_name='postmortem' AND column_name='reviewed_by_user_id'`,
		`SELECT to_regclass('organization_membership_user_idx') IS NULL`,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='session' AND column_name='credential_digest')`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['user_id','issuer','subject','email','display_name','disabled_at','created_at']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='app_user'`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['user_id','password_hash','changed_at']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='local_password'`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) =
			ARRAY['session_id','credential_digest','user_id','expires_at','created_at']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='session'`,
		`SELECT column_default = 'gen_random_uuid()' FROM information_schema.columns
			WHERE table_schema='public' AND table_name='app_user' AND column_name='user_id'`,
		`SELECT column_default = 'gen_random_uuid()' FROM information_schema.columns
			WHERE table_schema='public' AND table_name='session' AND column_name='session_id'`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns
			WHERE table_schema='public' AND table_name='oidc_sign_in_flow' AND column_name='org_id')`,
		`SELECT EXISTS (SELECT 1 FROM pg_constraint
			WHERE conrelid='organization_membership'::regclass
			  AND contype='u' AND pg_get_constraintdef(oid)='UNIQUE (user_id)')`,
		`SELECT array_agg(column_name::text ORDER BY ordinal_position) = ARRAY['org_id','user_id','role','created_at']
			FROM information_schema.columns WHERE table_schema='public' AND table_name='organization_membership'`,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='relay_bootstrap_token' AND column_name='bootstrap_digest')`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='incident' AND column_name='alert_event_count')`,
		`SELECT NOT EXISTS (SELECT 1 FROM pg_tables t WHERE schemaname='public' AND NOT EXISTS
			(SELECT 1 FROM pg_constraint c WHERE c.conrelid=(quote_ident(t.schemaname)||'.'||quote_ident(t.tablename))::regclass AND c.contype='p'))`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND column_name='org_id'
			AND (data_type <> 'uuid' OR (table_name NOT IN ('audit_event','session') AND is_nullable <> 'NO')))`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public'
			AND table_name <> 'river_queue' AND column_name='updated_at' AND column_default IS NOT NULL)`,
		`SELECT NOT EXISTS (SELECT 1 FROM information_schema.columns col WHERE col.table_schema='public' AND col.column_name='org_id'
			AND col.table_name <> 'organization' AND NOT EXISTS (
				SELECT 1 FROM pg_constraint c JOIN unnest(c.conkey) key(attnum) ON true
				JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=key.attnum
				WHERE c.contype='f' AND c.conrelid=col.table_name::regclass AND a.attname='org_id'))`,
	} {
		var ok bool
		if err := connection.QueryRow(ctx, assertion).Scan(&ok); err != nil || !ok {
			t.Fatalf("fresh schema assertion failed for %s: %v", assertion, err)
		}
	}
	var generatedID uuid.UUID
	var retention int
	if err := connection.QueryRow(ctx, `INSERT INTO organization (display_name)
		VALUES ('Defaulted') RETURNING org_id,audit_retention_days`).Scan(&generatedID, &retention); err != nil {
		t.Fatal(err)
	}
	if generatedID == uuid.Nil || retention != 90 {
		t.Fatalf("Organization defaults = %s/%d, want generated UUID and 90-day retention", generatedID, retention)
	}
	if _, err := connection.Exec(ctx, `INSERT INTO conversation(conversation_id, org_id, title)
		VALUES ($1, $2, 'Missing source')`, uuid.New(), generatedID); err == nil {
		t.Fatal("Conversation source defaulted instead of being required")
	}
	if _, err := connection.Exec(ctx, `INSERT INTO conversation(conversation_id, org_id, source, title)
		VALUES ($1, $2, 'email', 'Invalid source')`, uuid.New(), generatedID); err == nil {
		t.Fatal("Conversation accepted an invalid Source")
	}
	if _, err := connection.Exec(ctx, `INSERT INTO relay_registration
		(registration_id, org_id, credential_digest, cluster_fingerprint, relay_version, capabilities)
		VALUES ($1, $2, decode(repeat('01',32),'hex'), 'fingerprint', 'test', '{}'::jsonb)`,
		uuid.New(), uuid.New()); err == nil {
		t.Fatal("fresh schema accepted a tenant-root row without an Organization")
	}
}

func TestLifecycleMigrationPreservesRetainedInvestigationWithoutExecution(t *testing.T) {
	ctx := t.Context()
	dsn := postgresDSN(t)
	baseline, err := os.ReadFile("../../internal/migration/migrations/0001_initial.sql")
	if err != nil {
		t.Fatal(err)
	}
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	if _, err := connection.Exec(ctx, string(baseline)); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.Exec(ctx, `
		CREATE TABLE schema_migration (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
		INSERT INTO schema_migration (version) VALUES ('0001_initial');`); err != nil {
		t.Fatal(err)
	}
	org, retained, current, work := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	if _, err := connection.Exec(ctx, `INSERT INTO organization (org_id, display_name) VALUES ($1, 'Retained reports')`, org); err != nil {
		t.Fatal(err)
	}
	const summary = "The retained report remains readable."
	if _, err := connection.Exec(ctx, `
		INSERT INTO investigation (org_id, investigation_id, subject, window_from, window_until, status, concluded_at, conclusion)
		VALUES ($1, $2, 'Retained report', now() - interval '1 minute', now(), 2, now(), jsonb_build_object('summary', $4::text)),
		       ($1, $3, 'Current work', now() - interval '1 minute', now(), 1, NULL, '{}'::jsonb)`,
		org, retained, current, summary); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.Exec(ctx, `
		INSERT INTO agent_execution (org_id, execution_id, investigation_id) VALUES ($1, $2, $3)`,
		org, work, current); err != nil {
		t.Fatal(err)
	}
	database := openDatabaseForTest(t, dsn)
	applied, err := migrateTestDatabase(database, ctx)
	if err != nil || !reflect.DeepEqual(applied, currentMigrations[1:]) {
		t.Fatalf("forward migration = %v: %v", applied, err)
	}
	report, err := database.Investigation(ctx, org, retained)
	if err != nil || report.Status != investigation.StatusConcluded || report.Conclusion.Summary != summary {
		t.Fatalf("retained Investigation = %+v: %v", report, err)
	}
	owner, claim, err := database.ClaimNextAgentExecution(ctx, time.Minute)
	if err != nil || owner != org || claim.ID != work {
		t.Fatalf("current execution was not claimable after migration: %+v: %v", claim, err)
	}
}

func TestUnrecognizedMigrationLedgerIsRefusedWithoutMutation(t *testing.T) {
	for _, version := range []string{"0001_current_schema", "0025_schema_baseline", "9999_unknown"} {
		t.Run(version, func(t *testing.T) {
			ctx := context.Background()
			dsn := postgresDSN(t)
			connection, err := pgx.Connect(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = connection.Close(ctx) }()
			if _, err = connection.Exec(ctx, `
				CREATE TABLE schema_migration
				(
					version TEXT NOT NULL PRIMARY KEY,
					applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
				);
				CREATE TABLE legacy_marker(value TEXT NOT NULL);
				INSERT INTO legacy_marker(value) VALUES ('preserve me')`); err != nil {
				t.Fatal(err)
			}
			if _, err = connection.Exec(ctx,
				`INSERT INTO schema_migration(version) VALUES ($1)`, version); err != nil {
				t.Fatal(err)
			}

			database := openDatabaseForTest(t, dsn)
			_, err = migrateTestDatabase(database, ctx)
			if err == nil || !strings.Contains(err.Error(), "unrecognized version in the migration ledger") {
				t.Fatalf("migration error = %v, want an unsupported history refusal", err)
			}
			var marker string
			var versions []string
			if err = connection.QueryRow(ctx, `SELECT value FROM legacy_marker`).Scan(&marker); err != nil {
				t.Fatal(err)
			}
			if err = connection.QueryRow(ctx, `SELECT array_agg(version ORDER BY version) FROM schema_migration`).Scan(&versions); err != nil {
				t.Fatal(err)
			}
			if marker != "preserve me" || !reflect.DeepEqual(versions, []string{version}) {
				t.Fatalf("refusal mutated database: marker=%q versions=%v", marker, versions)
			}
		})
	}
}

func TestUnledgeredApplicationSchemaIsRefusedWithoutMutation(t *testing.T) {
	ctx := context.Background()
	dsn := postgresDSN(t)
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	if _, err = connection.Exec(ctx, `CREATE TABLE organization (legacy_value TEXT NOT NULL);
		INSERT INTO organization(legacy_value) VALUES ('preserve me')`); err != nil {
		t.Fatal(err)
	}

	database := openDatabaseForTest(t, dsn)
	_, err = migrateTestDatabase(database, ctx)
	if err == nil || !strings.Contains(err.Error(), "supported migration history") {
		t.Fatalf("unledgered schema error = %v, want an unsupported history refusal", err)
	}
	var marker string
	var ledgerAbsent bool
	if err = connection.QueryRow(ctx, `SELECT legacy_value FROM organization`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if err = connection.QueryRow(ctx, `SELECT to_regclass('schema_migration') IS NULL`).Scan(&ledgerAbsent); err != nil {
		t.Fatal(err)
	}
	if marker != "preserve me" || !ledgerAbsent {
		t.Fatalf("refusal mutated unledgered database: marker=%q ledger_absent=%v", marker, ledgerAbsent)
	}
}

func TestEmptyLedgerDoesNotMaskApplicationObjects(t *testing.T) {
	ctx := context.Background()
	dsn := postgresDSN(t)
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	if _, err = connection.Exec(ctx, `CREATE TABLE schema_migration
		(version TEXT NOT NULL PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now());
		CREATE TABLE organization (legacy_value TEXT NOT NULL);
		INSERT INTO organization(legacy_value) VALUES ('preserve me')`); err != nil {
		t.Fatal(err)
	}

	database := openDatabaseForTest(t, dsn)
	_, err = migrateTestDatabase(database, ctx)
	if err == nil || !strings.Contains(err.Error(), "supported migration history") {
		t.Fatalf("empty-ledger schema error = %v, want an unsupported history refusal", err)
	}
	var marker string
	var versions int
	if err = connection.QueryRow(ctx, `SELECT legacy_value FROM organization`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if err = connection.QueryRow(ctx, `SELECT count(*) FROM schema_migration`).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if marker != "preserve me" || versions != 0 {
		t.Fatalf("refusal mutated empty-ledger database: marker=%q versions=%d", marker, versions)
	}
}

func TestBaselineFailureRollsBackCompletely(t *testing.T) {
	ctx := context.Background()
	dsn := postgresDSN(t)
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	if _, err = connection.Exec(ctx, `
		CREATE SCHEMA migration_fixture;
		CREATE TABLE public.schema_migration (
			version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
		);
		CREATE FUNCTION migration_fixture.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.version = '0001_initial' AND to_regclass('public.organization') IS NOT NULL THEN
				RAISE EXCEPTION 'reject migration fixture' USING ERRCODE = '23514';
			END IF;
			RAISE EXCEPTION 'migration fixture reached without the baseline';
		END;
		$$;
		CREATE CONSTRAINT TRIGGER reject_migration_commit
			AFTER INSERT ON public.schema_migration DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW EXECUTE FUNCTION migration_fixture.reject_commit()`); err != nil {
		t.Fatal(err)
	}
	database := openDatabaseForTest(t, dsn)
	if applied, err := migrateTestDatabase(database, ctx); len(applied) != 0 || err == nil ||
		!strings.Contains(err.Error(), "committing migrations failed (SQLSTATE 23514)") {
		t.Fatalf("migration = %v, %v, want failure at commit after applying and recording the baseline", applied, err)
	}
	var tables, versions int
	if err = connection.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename <> 'schema_migration'),
		(SELECT count(*) FROM public.schema_migration)`).Scan(&tables, &versions); err != nil {
		t.Fatal(err)
	}
	if tables != 0 || versions != 0 {
		t.Fatalf("failed migration left %d application tables and %d ledger versions", tables, versions)
	}
	if _, err := connection.Exec(ctx, `DROP TRIGGER reject_migration_commit ON public.schema_migration`); err != nil {
		t.Fatal(err)
	}
	if applied, err := migrateTestDatabase(database, ctx); err != nil || !reflect.DeepEqual(applied, currentMigrations) {
		t.Fatalf("retry after failed migration = %v, %v", applied, err)
	}
}
