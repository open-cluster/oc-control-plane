package deployment_test

import (
	"bytes"
	"encoding/base64"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestComposePreparationPreservesAndRequiresDeploymentSecrets(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("POSIX shell is unavailable")
	}
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("OpenSSL is unavailable")
	}
	script, err := os.ReadFile("../../deploy/compose/prepare.sh")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	docker := "#!/bin/sh\n[ \"$1 $2\" = 'volume ls' ] || exit 2\n" +
		"case \"$*\" in *label=*) [ \"${OC_TEST_WITHOUT_LABELS:-}\" != 1 ] || exit 0;; esac\n" +
		"printf '%s' \"${OC_TEST_DATABASE_VOLUME:-}\"\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(docker), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("COMPOSE_PROJECT_NAME", "opencluster-test")
	t.Setenv("OC_TEST_WITHOUT_LABELS", "")
	t.Setenv("OPENCLUSTER_POSTGRES_PASSWORD_FILE", "")
	t.Setenv("OPENCLUSTER_DATABASE_DSN_FILE", "")
	t.Setenv("OPENCLUSTER_ENCRYPTION_KEY_FILE", "")
	t.Setenv("OC_TEST_DATABASE_VOLUME", "")

	newInstall := func() (string, func() ([]byte, error)) {
		t.Helper()
		root := t.TempDir()
		scriptPath := filepath.Join(root, "deploy", "compose", "prepare.sh")
		if err := os.MkdirAll(filepath.Dir(scriptPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(scriptPath, script, 0o700); err != nil {
			t.Fatal(err)
		}
		return root, func() ([]byte, error) {
			command := exec.CommandContext(t.Context(), sh, filepath.ToSlash(scriptPath), "openrouter", "vendor/model")
			return command.CombinedOutput()
		}
	}
	root, prepare := newInstall()
	if output, err := prepare(); err != nil {
		t.Fatalf("preparing a fresh installation: %v: %s", err, output)
	}
	secretDir := filepath.Join(root, ".secrets", "bundled")
	password := readDeploymentSecret(t, secretDir, "postgres-password")
	dsn, err := url.Parse(string(readDeploymentSecret(t, secretDir, "postgres-dsn")))
	if err != nil || dsn.User == nil {
		t.Fatal("preparation did not write a valid PostgreSQL DSN")
	}
	if dsnPassword, ok := dsn.User.Password(); !ok || dsnPassword != string(password) {
		t.Fatal("PostgreSQL password and DSN disagree")
	}
	key := readDeploymentSecret(t, secretDir, "encryption-key")
	if decoded, err := base64.StdEncoding.DecodeString(string(key)); err != nil || len(decoded) != 32 {
		t.Fatal("preparation did not write a 32-byte base64 key")
	}
	if output, err := prepare(); err != nil {
		t.Fatalf("preparing a second time: %v: %s", err, output)
	}
	if !bytes.Equal(key, readDeploymentSecret(t, secretDir, "encryption-key")) ||
		!bytes.Equal(password, readDeploymentSecret(t, secretDir, "postgres-password")) {
		t.Fatal("repeating preparation changed the credentials")
	}
	if err := os.Remove(filepath.Join(secretDir, "encryption-key")); err != nil {
		t.Fatal(err)
	}
	if output, err := prepare(); err == nil || !strings.Contains(string(output), "original") {
		t.Fatal("an existing deployment with a missing encryption key must request recovery")
	}

	if err := os.WriteFile(filepath.Join(secretDir, "encryption-key"), key, 0o600); err != nil {
		t.Fatal(err)
	}
	if output, err := prepare(); err != nil {
		t.Fatalf("preparing after restoration: %v: %s", err, output)
	}
	if !bytes.Equal(key, readDeploymentSecret(t, secretDir, "encryption-key")) {
		t.Fatal("preparation changed the restored encryption key")
	}

	t.Setenv("OC_TEST_DATABASE_VOLUME", "opencluster-test_postgres_data")
	t.Setenv("OC_TEST_WITHOUT_LABELS", "1")
	root, prepare = newInstall()
	if output, err := prepare(); err == nil || !strings.Contains(string(output), "original") {
		t.Fatal("an existing PostgreSQL volume must prevent first-install key generation")
	}
	if _, err := os.Stat(filepath.Join(root, ".secrets", "bundled")); !os.IsNotExist(err) {
		t.Fatalf("unexpected bundled secret directory: %v", err)
	}

	t.Setenv("OC_TEST_DATABASE_VOLUME", "")
	t.Setenv("OPENCLUSTER_DATABASE_DSN_FILE", "/external/database-dsn")
	root, prepare = newInstall()
	if output, err := prepare(); err == nil || !strings.Contains(string(output), "original") {
		t.Fatal("an externally configured database must prevent bundled secret generation")
	}
	if _, err := os.Stat(filepath.Join(root, ".secrets", "bundled")); !os.IsNotExist(err) {
		t.Fatalf("unexpected bundled secret directory for external database: %v", err)
	}
}

func readDeploymentSecret(t *testing.T, directory, name string) []byte {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(directory, name))
	if err != nil || len(content) == 0 {
		t.Fatalf("could not read the prepared %s: %v", name, err)
	}
	return content
}
