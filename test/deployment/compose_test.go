package deployment_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestComposePublishesOnlyTheControlPlaneAPI(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		if os.Getenv("OC_REQUIRE_CONTAINERS") == "1" {
			t.Fatal(err)
		}
		t.Skip("Docker CLI is unavailable")
	}
	command := exec.Command("docker", "compose", "-f", "deploy/compose/compose.yaml", "--profile", "migration", "config", "--no-interpolate", "--format", "json")
	command.Dir = "../.."
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("resolving Compose: %v: %s", err, output)
	}
	var configuration struct {
		Services map[string]struct {
			Ports       []json.RawMessage `json:"ports"`
			Environment map[string]string `json:"environment"`
			Entrypoint  []string          `json:"entrypoint"`
			Profiles    []string          `json:"profiles"`
		} `json:"services"`
	}
	if err := json.Unmarshal(output, &configuration); err != nil {
		t.Fatal(err)
	}
	for name := range configuration.Services {
		if name != "postgres" && name != "control-plane" && name != "migration" && name != "relay-tls" {
			t.Errorf("unexpected Compose service %q", name)
		}
	}
	migration := configuration.Services["migration"]
	if len(migration.Profiles) != 1 || migration.Profiles[0] != "migration" ||
		len(migration.Entrypoint) != 1 || migration.Entrypoint[0] != "/usr/local/bin/migration" ||
		len(migration.Environment) != 1 || migration.Environment["OC_DATABASE_DSN_FILE"] != "/run/secrets/postgres_dsn" ||
		len(migration.Ports) != 0 {
		t.Fatalf("migration must be explicit and receive only database configuration: %+v", migration)
	}
	api, found := configuration.Services["control-plane"]
	if !found || len(api.Ports) != 1 {
		t.Fatalf("control plane must publish one API port: %+v", api.Ports)
	}
	var port struct {
		HostIP    string `json:"host_ip"`
		Target    int    `json:"target"`
		Published string `json:"published"`
	}
	if err := json.Unmarshal(api.Ports[0], &port); err != nil {
		t.Fatal(err)
	}
	if port.HostIP != "127.0.0.1" || port.Target != 8081 || port.Published != "8081" {
		t.Errorf("API port mapping = %+v, want 127.0.0.1:8081:8081", port)
	}
	if api.Environment["OC_SERVER_ADDRESS"] != ":8081" ||
		!strings.Contains(api.Environment["OC_PUBLIC_URL"], "http://localhost:8081") {
		t.Fatalf("backend listener and public defaults disagree with the port mapping: %+v", api.Environment)
	}
	if len(configuration.Services["postgres"].Ports) != 0 {
		t.Error("PostgreSQL must not publish a host port")
	}
	if strings.Contains(string(output), "BOOTSTRAP_TOKEN") {
		t.Fatal("Compose must not require an administrator bootstrap credential")
	}
}

func TestHelmRequiresAnExplicitPublicOrigin(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm CLI is unavailable")
	}
	command := exec.Command("helm", "template", "opencluster", "deploy/helm/opencluster",
		"--set", "image.repository=registry.example.com/opencluster",
		"--set", "image.tag=v0.1.0")
	command.Dir = "../.."
	output, err := command.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "server.publicURL") {
		t.Fatalf("chart must require the public origin: %v: %s", err, output)
	}
	command = exec.Command("helm", "template", "opencluster", "deploy/helm/opencluster",
		"--set", "server.publicURL=https://console.example.com")
	command.Dir = "../.."
	output, err = command.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "image.repository") {
		t.Fatalf("chart must require a release image: %v: %s", err, output)
	}
	command = exec.Command("helm", "template", "opencluster", "deploy/helm/opencluster",
		"--set", "server.publicURL=https://console.example.com",
		"--set", "image.repository=registry.example.com/opencluster",
		"--set", "image.tag=v0.1.0",
		"--set", "github.appID=12345")
	command.Dir = "../.."
	output, err = command.CombinedOutput()
	if err != nil {
		t.Fatalf("rendering with public origin: %v: %s", err, output)
	}
	for _, expected := range []string{"value: \"https://console.example.com\"", "containerPort: 8081", "port: 8081",
		"registry.example.com/opencluster:v0.1.0", "imagePullPolicy: IfNotPresent"} {
		if !strings.Contains(string(output), expected) {
			t.Errorf("rendered deployment is missing %q", expected)
		}
	}
	if strings.Contains(string(output), "OC_GITHUB_CLIENT_SECRET") || strings.Contains(string(output), "OC_GITHUB_CLIENT_ID") {
		t.Fatal("App-key-only reads must not require OAuth credentials")
	}
	if !strings.Contains(string(output), "httpGet:") {
		t.Fatal("Helm must retain HTTP readiness and liveness probes")
	}
	if strings.Contains(string(output), "OC_AI_PROVIDER") || strings.Contains(string(output), "OC_AI_MODEL") ||
		strings.Contains(string(output), "OC_AI_API_KEY_FILE") {
		t.Fatal("Helm must leave model generation disabled until an operator configures an exact provider and model")
	}
	if strings.Contains(string(output), "kind: Job") {
		t.Fatal("a normal Helm deployment must not run migrations")
	}

	modelArgs := []string{"template", "opencluster", "deploy/helm/opencluster",
		"--set", "server.publicURL=https://console.example.com",
		"--set", "image.repository=registry.example.com/opencluster", "--set", "image.tag=v0.1.0",
		"--set", "model.provider=openrouter"}
	command = exec.Command("helm", modelArgs...)
	command.Dir = "../.."
	output, err = command.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "model.name") {
		t.Fatalf("Helm must require an exact model when a provider is set: %v: %s", err, output)
	}

	command = exec.Command("helm", append(modelArgs, "--set", "model.name=vendor/model")...)
	command.Dir = "../.."
	output, err = command.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "vendor/model") ||
		!strings.Contains(string(output), "OC_AI_API_KEY_FILE") {
		t.Fatalf("explicit model settings must configure generation: %v: %s", err, output)
	}

	command = exec.Command("helm", "template", "opencluster", "deploy/helm/opencluster",
		"--show-only", "templates/migration-job.yaml", "--set", "migration.enabled=true",
		"--set", "server.publicURL=https://console.example.com",
		"--set", "image.repository=registry.example.com/opencluster", "--set", "image.tag=v0.1.0")
	command.Dir = "../.."
	output, err = command.CombinedOutput()
	if err != nil {
		t.Fatalf("rendering migration Job: %v: %s", err, output)
	}
	for _, expected := range []string{"kind: Job", "/usr/local/bin/migration", "OC_DATABASE_DSN_FILE",
		"registry.example.com/opencluster:v0.1.0"} {
		if !strings.Contains(string(output), expected) {
			t.Errorf("migration Job is missing %q", expected)
		}
	}
	if strings.Contains(string(output), "OC_ENCRYPTION_KEY_FILE") || strings.Contains(string(output), "OC_AI_API_KEY_FILE") {
		t.Fatal("migration Job must receive only the database credential")
	}
}
