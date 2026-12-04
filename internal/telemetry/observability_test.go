package observability_test

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"

	"github.com/open-cluster/oc-control-plane/internal/telemetry"
)

func TestMetricsIdentifyServiceWithoutSyntheticVersion(t *testing.T) {
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
	telemetry, err := observability.Start(t.Context(), observability.Options{
		ServiceName: "oc-control-plane",
		LogOutput:   io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := telemetry.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})

	counter, err := otel.Meter("test").Int64Counter("test_requests")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(t.Context(), 1)

	recorder := httptest.NewRecorder()
	telemetry.MetricsHandler.ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	for line := range strings.SplitSeq(recorder.Body.String(), "\n") {
		if !strings.HasPrefix(line, "target_info{") {
			continue
		}
		if !strings.Contains(line, `service_name="oc-control-plane"`) {
			t.Fatalf("missing service identity: %s", line)
		}
		if strings.Contains(line, "service_version=") {
			t.Fatalf("metrics carry a synthetic service version: %s", line)
		}
		return
	}
	t.Fatal("metrics omit the target_info sample")
}
