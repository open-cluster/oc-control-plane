package controlplane

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

const completionProcessConfig = "OC_TEST_COMPLETION_CONFIG_FILE"

type completionFixture struct {
	Config   config.Config
	ModelURL string
}

func TestCompletionProcessHelper(t *testing.T) {
	path := os.Getenv(completionProcessConfig)
	if path == "" {
		return
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fixture completionFixture
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatal(err)
	}
	if err := app.Run(context.Background(), fixture.Config, os.Stderr, app.Options{ModelBaseURL: fixture.ModelURL}); err != nil {
		t.Fatal(err)
	}
}

func startCompletionProcess(t *testing.T, cfg config.Config, modelURL string) (string, func()) {
	t.Helper()
	cfg.HTTPListenAddress = freeAddress(t)
	cfg.PublicURL = "http://" + cfg.HTTPListenAddress
	cfg.ModelProvider, cfg.ModelName, cfg.ModelAPIKey = "openrouter", "z-ai/glm-4.7", "scripted-model-key"
	contents, err := json.Marshal(completionFixture{Config: cfg, ModelURL: modelURL})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "process.json")
	if err := os.WriteFile(path, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestCompletionProcessHelper$")
	command.Env = append(os.Environ(), completionProcessConfig+"="+path)
	logs := &syncBuffer{}
	command.Stdout, command.Stderr = logs, logs
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	kill := func() { once.Do(func() { _ = command.Process.Kill(); _ = command.Wait() }) }
	t.Cleanup(kill)
	client := &http.Client{Timeout: time.Second}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		response, err := client.Get(cfg.PublicURL + "/healthz")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return cfg.HTTPListenAddress, kill
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("completion process did not listen: %s", logs.String())
	return "", kill
}

func TestCompletionSurvivesProcessInterruption(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, ok := readRecoveryProviderRequest(t, w, r)
		if !ok {
			return
		}
		if request.Stream {
			writeRecoveryText(w, "No cause established.")
			return
		}
		if !request.offers("generate_structured_output") {
			t.Error("completion did not request a structured conclusion")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		writeRecoveryTool(w, false, "report", "generate_structured_output", `{
            "status":"inconclusive","summary":"Investigation completed.","impact":{"summary":"Impact is not established."}
        }`)
	}))
	t.Cleanup(provider.Close)
	var cfg config.Config
	address := freeAddress(t)
	running := startControlPlaneRunning(t, func(value *config.Config) {
		value.HTTPListenAddress = address
		cfg = *value
	}, app.Options{})
	plane := &integrationPlane{controlPlane: running, api: address, intake: address}
	plane.shutdown()
	if plane.exitErr != nil {
		t.Fatal(plane.exitErr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	database, err := pgx.Connect(ctx, cfg.DatabaseDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	_, err = database.Exec(ctx, `
		CREATE FUNCTION pause_completion() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(4867);
			RETURN NEW;
		END $$;
		CREATE TRIGGER pause_completion BEFORE UPDATE OF conclusion ON investigation
		FOR EACH ROW WHEN (OLD.conclusion = '{}'::jsonb AND NEW.conclusion <> '{}'::jsonb)
		EXECUTE FUNCTION pause_completion();
		SELECT pg_advisory_lock(4867)`)
	if err != nil {
		t.Fatal(err)
	}
	var kill func()
	plane.api, kill = startCompletionProcess(t, cfg, provider.URL)
	_, interrupted := plane.openConversation(t, "interrupted completion", "investigate checkout")
	paused := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		if err := database.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'advisory')`).Scan(&paused); err != nil {
			t.Fatal(err)
		}
		if paused {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !paused {
		t.Fatal("completion never reached the paused terminal transaction")
	}
	pending := openEventStream(t, plane, interrupted)
	scanner := bufio.NewScanner(pending.Body)
	if !scanner.Scan() || scanner.Text() != "event: snapshot" || !scanner.Scan() {
		_ = pending.Body.Close()
		t.Fatalf("reading the uncommitted snapshot: %v", scanner.Err())
	}
	snapshots := assertSerializedSnapshots(t, scanner.Text())
	_ = pending.Body.Close()
	if snapshots[0]["status"] != "running" || snapshots[0]["conclusionUrl"] != nil {
		t.Fatalf("stream saw a partial completion: %v", snapshots[0])
	}
	kill()
	if _, err := database.Exec(ctx, `SELECT pg_advisory_unlock(4867);
		DROP TRIGGER pause_completion ON investigation; DROP FUNCTION pause_completion()`); err != nil {
		t.Fatal(err)
	}
	var status string
	var noEnding, noResult bool
	if err := database.QueryRow(ctx, `SELECT e.status, i.concluded_at IS NULL, i.conclusion = '{}'::jsonb
		FROM investigation i JOIN agent_execution e USING (org_id, investigation_id)
		WHERE i.investigation_id = $1 AND i.org_id = $2`, interrupted, surfaceOrg).
		Scan(&status, &noEnding, &noResult); err != nil {
		t.Fatal(err)
	}
	if status != "running" || !noEnding || !noResult {
		t.Fatal("interrupted transaction left a partial outcome")
	}
	if _, err := database.Exec(ctx, `UPDATE agent_execution SET lease_expires_at = clock_timestamp() - interval '1 second'
		WHERE investigation_id = $1 AND org_id = $2`, interrupted, surfaceOrg); err != nil {
		t.Fatal(err)
	}
	plane.api, kill = startCompletionProcess(t, cfg, provider.URL)
	response := openEventStream(t, plane, interrupted)
	_, err = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatalf("waiting for the resumed reply: %v", err)
	}
	assertCompletedSnapshot(t, plane, interrupted)
	_, completed := plane.openConversation(t, "committed completion", "investigate checkout")
	before := plane.awaitInvestigation(t, completed)
	kill()
	plane.api, _ = startCompletionProcess(t, cfg, provider.URL)
	code, after := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+completed, nil)
	if code != http.StatusOK || before != after {
		t.Fatalf("restart changed the committed outcome: status=%d, before=%s, after=%s", code, before, after)
	}
	assertCompletedSnapshot(t, plane, completed)
}

func assertCompletedSnapshot(t *testing.T, plane *integrationPlane, turn string) {
	t.Helper()
	status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+turn+"/events", nil)
	if status != http.StatusOK {
		t.Fatalf("replay = %d: %s", status, body)
	}
	snapshots := assertSerializedSnapshots(t, body)
	if len(snapshots) != 1 || snapshots[0]["status"] != "completed" ||
		snapshots[0]["conclusionUrl"] != "/api/v1/investigations/"+turn {
		t.Fatalf("expected one completed snapshot after restart: %s", body)
	}
}
