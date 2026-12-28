package observability

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const runtimeMeter = "github.com/open-cluster/oc-control-plane/runtime"

// Record timings only after their owning operation has committed.
func duration(ctx context.Context, name string, elapsed time.Duration, labels ...attribute.KeyValue) {
	histogram, err := otel.Meter(runtimeMeter).Float64Histogram(name, metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 900, 1800, 3600))
	if err == nil {
		histogram.Record(ctx, max(0, elapsed.Seconds()), metric.WithAttributes(labels...))
	}
}

func ExecutionFinished(ctx context.Context, kind, status, reason string, queuedAt, startedAt time.Time, parked time.Duration, input, output int64) {
	elapsed := time.Since(startedAt)
	profile := attribute.String("profile", kind)
	duration(ctx, "oc.execution.duration", elapsed, profile, attribute.String("status", status), attribute.String("reason", reason))
	if !queuedAt.IsZero() {
		duration(ctx, "oc.execution.queue", startedAt.Sub(queuedAt), profile)
	}
	duration(ctx, "oc.execution.active", elapsed-parked, profile)
	if parked > 0 {
		duration(ctx, "oc.execution.parked", parked, profile)
	}
	tokens(ctx, "oc.execution.tokens", "input", input)
	tokens(ctx, "oc.execution.tokens", "output", output)
}

func ToolFinished(ctx context.Context, elapsed time.Duration, outcome string, sourcePartial, retentionClipped, modelClipped bool) {
	duration(ctx, "oc.tool.duration", elapsed, attribute.String("outcome", outcome), attribute.Bool("source_partial", sourcePartial),
		attribute.Bool("retention_clipped", retentionClipped), attribute.Bool("model_clipped", modelClipped))
}

func Recovery(ctx context.Context, outcome string) {
	counter, err := otel.Meter(runtimeMeter).Int64Counter("oc.execution.recovery")
	if err == nil {
		counter.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
	}
}

func tokens(ctx context.Context, name, kind string, count int64) {
	if count <= 0 {
		return
	}
	counter, err := otel.Meter(runtimeMeter).Int64Counter(name)
	if err == nil {
		counter.Add(ctx, count, metric.WithAttributes(attribute.String("kind", kind)))
	}
}

// Model calls count newly observed usage, excluding checkpoint restoration.
func ModelUsage(ctx context.Context, input, output, cacheRead, cacheWrite int64) {
	tokens(ctx, "oc.model.observed_tokens", "input", input)
	tokens(ctx, "oc.model.observed_tokens", "output", output)
	tokens(ctx, "oc.model.observed_tokens", "cache_read", cacheRead)
	tokens(ctx, "oc.model.observed_tokens", "cache_write", cacheWrite)
}

func RelaySession(ctx context.Context) func() {
	active, err := otel.Meter(runtimeMeter).Int64UpDownCounter("oc.relay.sessions")
	if err != nil {
		return func() {}
	}
	active.Add(ctx, 1)
	return func() { active.Add(ctx, -1) }
}

func RelayDispatch(ctx context.Context, age time.Duration) {
	duration(ctx, "oc.relay.job_age", age)
}

func ExecutionTransitions(ctx context.Context, cancelled, interrupted int64) {
	if cancelled > 0 {
		if counter, err := otel.Meter(runtimeMeter).Int64Counter("oc.execution.cancellations"); err == nil {
			counter.Add(ctx, cancelled)
		}
	}
	if interrupted > 0 {
		if counter, err := otel.Meter(runtimeMeter).Int64Counter("oc.tool.interruptions"); err == nil {
			counter.Add(ctx, interrupted)
		}
	}
}
