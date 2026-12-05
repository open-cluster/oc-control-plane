package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func secretFile(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func lookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) { value, ok := values[key]; return value, ok }
}

func essentialEnvironment(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		EnvDatabaseDSNFile: secretFile(t, "postgres://user:password@localhost/opencluster"),
		EnvSealingKeyFile:  secretFile(t, strings.Repeat("k", 32)),
		EnvModelProvider:   "anthropic", EnvModelName: "model",
		EnvModelKeyFile: secretFile(t, "model-key"),
	}
}

func TestMissingSecretsNameDirectAndFileInputs(t *testing.T) {
	t.Run("database", func(t *testing.T) {
		values := essentialEnvironment(t)
		delete(values, EnvDatabaseDSNFile)
		_, err := Load(lookup(values))
		if err == nil || !strings.Contains(err.Error(), EnvDatabaseDSN+" or "+EnvDatabaseDSNFile) {
			t.Fatalf("missing database secret = %v", err)
		}
	})

	t.Run("model", func(t *testing.T) {
		values := essentialEnvironment(t)
		delete(values, EnvModelKeyFile)
		_, err := Load(lookup(values))
		if err == nil || !strings.Contains(err.Error(), EnvModelKey+" or "+EnvModelKeyFile) {
			t.Fatalf("missing model secret = %v", err)
		}
	})
}

func TestRecoveryNeedsOnlyDeploymentDatabaseConfiguration(t *testing.T) {
	values := map[string]string{EnvDatabaseDSNFile: secretFile(t, "postgres://user:password@localhost/opencluster"), EnvModelProvider: "anthropic"}
	dsn, err := LoadDatabase(lookup(values))
	if err != nil || dsn != "postgres://user:password@localhost/opencluster" {
		t.Fatalf("recovery database configuration failed: %v", err)
	}
}

func TestLoadUsesSafeDefaultsAndTheEssentialOSSSurface(t *testing.T) {
	values := essentialEnvironment(t)
	cfg, err := Load(lookup(values))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPListenAddress != ":8081" {
		t.Fatalf("shared HTTP default = %q", cfg.HTTPListenAddress)
	}
	if cfg.PublicURL != "http://localhost:8081" {
		t.Fatalf("public URL default = %q", cfg.PublicURL)
	}
	if cfg.ExecutionWorkers != 8 || cfg.MaxPendingInvestigations != 100 {
		t.Fatalf("investigation defaults = workers %d pending %d",
			cfg.ExecutionWorkers, cfg.MaxPendingInvestigations)
	}
}

func TestLoadPublicBrowserOrigins(t *testing.T) {
	for _, test := range []struct{ input, normalized string }{
		{"https://console.example.com", "https://console.example.com"},
		{" HTTPS://Console.Example.COM:443/ ", "https://console.example.com:443"},
		{"https://192.0.2.1:8443", "https://192.0.2.1:8443"},
		{"https://[2001:db8::1]", "https://[2001:db8::1]"},
		{"https://[2001:0db8:0:0:0:0:0:1]", "https://[2001:db8::1]"},
		{"https://[::ffff:192.0.2.1]", ""},
		{"http://localhost:8081/", "http://localhost:8081"},
		{"http://127.0.0.1:8081", "http://127.0.0.1:8081"},
		{"http://[::1]:8081", "http://[::1]:8081"},
		{"ftp://localhost", ""}, {"http://console.example.com", ""},
		{"http://localhost.example.com", ""}, {"http://127.0.0.2", ""},
		{"https://user:private@console.example.com", ""},
		{"https://console.example.com/path", ""}, {"https://console.example.com//", ""},
		{"https://console.example.com/%2f", ""},
		{"https://console.example.com?private=value", ""}, {"https://console.example.com?", ""},
		{"https://console.example.com#private", ""}, {"https://console.example.com#", ""},
		{"https://:8081", ""},
		{"https://999.1.2.3", ""},
		{"https://0x7f000001", ""},
		{"https://İ.example.com", ""},
		{"https://[localhost]", ""}, {"https://::1", ""},
		{"https://console.example.com:", ""}, {"https://console.example.com:zero", ""},
		{"https://console.example.com:0", ""}, {"https://console.example.com:65536", ""},
	} {
		t.Run(test.input, func(t *testing.T) {
			values := essentialEnvironment(t)
			values[EnvPublicURL] = test.input
			cfg, err := Load(lookup(values))
			if test.normalized == "" {
				if err == nil || !strings.Contains(err.Error(), EnvPublicURL) || strings.Contains(err.Error(), "private") {
					t.Fatalf("origin was accepted or its error was unsafe: %v", err)
				}
			} else if err != nil || cfg.PublicURL != test.normalized {
				t.Fatalf("origin=%q error=%v, want %q", cfg.PublicURL, err, test.normalized)
			}
		})
	}
}

func TestRetiredConfigurationFileRequiresExplicitMigration(t *testing.T) {
	values := essentialEnvironment(t)
	values["OC_CONFIG_FILE"] = secretFile(t, "server:\n  publicURL: https://console.example.com\n")

	_, serviceErr := Load(lookup(values))
	_, databaseErr := LoadDatabase(lookup(values))
	for command, err := range map[string]error{"service": serviceErr, "database commands": databaseErr} {
		if err == nil || !strings.Contains(err.Error(), "OC_CONFIG_FILE") ||
			!strings.Contains(err.Error(), "environment") {
			t.Errorf("%s must identify the YAML-to-environment migration: %v", command, err)
		}
	}
}

func TestLoadUsesInternalExecutionLimits(t *testing.T) {
	values := essentialEnvironment(t)
	values["OC_INVESTIGATION_WORKERS"] = "3"
	values["OC_MAX_PENDING_INVESTIGATIONS_PER_ORGANIZATION"] = "40"
	cfg, err := Load(lookup(values))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ExecutionWorkers != 8 || cfg.MaxPendingInvestigations != 100 {
		t.Fatalf("unexpected worker and Investigation admission limits: %d, %d",
			cfg.ExecutionWorkers, cfg.MaxPendingInvestigations)
	}
}

func TestRetiredModelOutputLimitRequiresExplicitRemoval(t *testing.T) {
	values := essentialEnvironment(t)
	values["OC_AI_MAX_OUTPUT_SIZE"] = "1024"
	if _, err := Load(lookup(values)); err == nil || !strings.Contains(err.Error(), "OC_AI_MAX_OUTPUT_SIZE") {
		t.Fatalf("retired output limit must not be silently ignored: %v", err)
	}
}

func TestMountedSealingKeyAndExplicitOverride(t *testing.T) {
	mounted := secretFile(t, strings.Repeat("k", 32))
	key, err := sealingKey(lookup(nil), mounted)
	if err != nil || string(key) != strings.Repeat("k", 32) {
		t.Fatalf("mounted deployment key was not loaded: %v", err)
	}

	override := secretFile(t, strings.Repeat("o", 32))
	key, err = sealingKey(lookup(map[string]string{EnvSealingKeyFile: override}), mounted)
	if err != nil || string(key) != strings.Repeat("o", 32) {
		t.Fatalf("explicit existing key must take precedence: %v", err)
	}
	if _, err := sealingKey(lookup(map[string]string{EnvSealingKeyFile: "missing-key"}), mounted); err == nil {
		t.Fatal("a missing explicit key must not fall back to the mounted key")
	}
	if _, err := sealingKey(lookup(map[string]string{EnvSealingKey: strings.Repeat("x", 31)}), mounted); err == nil {
		t.Fatal("an invalid explicit key must not fall back to the mounted key")
	}
	if err := os.WriteFile(mounted, []byte("invalid-key"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sealingKey(lookup(nil), mounted); err == nil {
		t.Fatal("an invalid mounted key must fail configuration")
	}
	if err := os.Remove(mounted); err != nil {
		t.Fatal(err)
	}
	key, err = sealingKey(lookup(nil), mounted)
	if err != nil || key != nil {
		t.Fatalf("missing deployment key must not generate a replacement: %v", err)
	}
	if _, err := os.Stat(mounted); !os.IsNotExist(err) {
		t.Fatal("reading configuration created a replacement key")
	}
}

func TestLoadRejectsPartialOIDCConfiguration(t *testing.T) {
	values := essentialEnvironment(t)
	values[EnvOIDCIssuer] = "https://identity.example.com"
	if _, err := Load(lookup(values)); err == nil || !strings.Contains(err.Error(), EnvOIDCClientID) {
		t.Fatalf("partial OIDC configuration = %v", err)
	}
}
