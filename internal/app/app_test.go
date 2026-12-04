package app_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

func TestStartupLogIdentifiesServiceWithoutSyntheticVersion(t *testing.T) {
	var logs bytes.Buffer
	err := app.Run(t.Context(), config.Config{}, &logs, app.Options{})
	if err == nil || !strings.Contains(err.Error(), "database connection string is required") {
		t.Fatalf("starting without a database connection string: %v", err)
	}

	var entry struct {
		Message string          `json:"msg"`
		Service string          `json:"service"`
		Version json.RawMessage `json:"version"`
	}
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("decoding startup log: %v", err)
	}
	if entry.Message != "OpenCluster starting" || entry.Service != "oc-control-plane" {
		t.Fatalf("unexpected startup log: %s", logs.Bytes())
	}
	if entry.Version != nil {
		t.Fatalf("startup log carries a synthetic version: %s", logs.Bytes())
	}
}
