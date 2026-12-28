package sse

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"

	"github.com/open-cluster/oc-control-plane/internal/execution"
)

func TestDraftSuffixUsesOnlyAppendsWithinTheSameModelCall(t *testing.T) {
	previous := execution.Snapshot{Status: execution.Running, DraftID: "call-1", DraftText: "Hello"}
	for _, tc := range []struct {
		name     string
		id       string
		text     string
		revision int64
		status   execution.Status
		want     string
	}{
		{"append", "call-1", "Hello again", 0, execution.Running, " again"},
		{"model call reset with same prefix", "call-2", "Hello again", 0, execution.Running, ""},
		{"non-growing update", "call-1", "Hell", 0, execution.Running, ""},
		{"steering update", "call-1", "Hello again", 1, execution.Running, ""},
		{"terminal", "call-1", "Hello again", 0, execution.Completed, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := execution.Snapshot{Status: tc.status, DraftID: tc.id, DraftText: tc.text, SteeringRevision: tc.revision}
			if got := draftSuffix(previous, current); got != tc.want {
				t.Fatalf("suffix = %q, want %q", got, tc.want)
			}
		})
	}
}

// The HTTP stream reads durable state independently from the model's live updates.
func TestLiveTextDeliveryDoesNotReadDurableStateForEveryChunk(t *testing.T) {
	org, id, lease := uuid.New(), uuid.New(), uuid.New()
	principal, err := authz.NewPrincipal(uuid.New(), uuid.New(), "Operator", "operator@example.test",
		authz.Membership{Organization: org, Role: authz.Admin})
	if err != nil {
		t.Fatal(err)
	}
	live := &execution.Live{}
	publish, end := live.Begin(org, id, lease)
	defer end()
	publish("first", "initial")
	var state atomic.Pointer[execution.Snapshot]
	state.Store(&execution.Snapshot{ExecutionID: id, Status: execution.Running, LeaseToken: lease})
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(authz.WithPrincipal(r.Context(), principal))
		Stream(w, r, nil, func(*http.Request) (authz.Principal, error) { return principal, nil },
			authz.ConversationRead, true, live, func(context.Context) (execution.Snapshot, error) {
				reads.Add(1)
				return *state.Load(), nil
			}, func(w http.ResponseWriter, _ *http.Request, err error) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			})
	}))
	defer server.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Get(server.URL + "?format=delta")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	scanner := bufio.NewScanner(res.Body)
	event, data := readSSEEvent(t, scanner)
	var initial execution.Snapshot
	if err := json.Unmarshal([]byte(data), &initial); err != nil || event != "snapshot" || initial.DraftText != "initial" {
		t.Fatalf("initial event: %s %s", event, data)
	}
	text := "initial"
	const chunks = 25
	for range chunks {
		text += "x"
		publish("first", text)
		event, data = readSSEEvent(t, scanner)
		var delta struct{ Text string }
		if err := json.Unmarshal([]byte(data), &delta); err != nil || event != "text-delta" || delta.Text != "x" {
			t.Fatalf("delta event: %s %s", event, data)
		}
	}
	if reads.Load() >= chunks {
		t.Fatalf("live updates made %d durable reads for %d chunks", reads.Load(), chunks)
	}
	publish("second", text+"x")
	event, data = readSSEEvent(t, scanner)
	var reset execution.Snapshot
	if err := json.Unmarshal([]byte(data), &reset); err != nil || event != "snapshot" || reset.DraftText != text+"x" {
		t.Fatalf("reset event: %s %s", event, data)
	}
	state.Store(&execution.Snapshot{ExecutionID: id, Status: execution.Completed, Message: &execution.CommittedMessage{Sequence: 2, Text: "committed"}})
	end()
	event, data = readSSEEvent(t, scanner)
	var final execution.Snapshot
	if err := json.Unmarshal([]byte(data), &final); err != nil || event != "snapshot" || final.Status != execution.Completed || final.Message == nil || final.Message.Text != "committed" || final.DraftText != "" {
		t.Fatalf("terminal event: %s %s", event, data)
	}
}

func TestOpenUIStreamNegotiatesPreviewAndDelta(t *testing.T) {
	org, id, lease := uuid.New(), uuid.New(), uuid.New()
	live := &execution.Live{}
	publish, end := live.Begin(org, id, lease)
	defer end()
	read := func(context.Context) (execution.Snapshot, error) {
		return execution.Snapshot{ExecutionID: id, LeaseToken: lease, Status: execution.Running, ContentFormat: execution.OpenUIFormat}, nil
	}
	publish("reply", "root = Answer(")
	old := openTestChatStream(t, org, live, "?format=delta", read)
	_, raw := readSSEEvent(t, old)
	if strings.Contains(raw, "root =") || !strings.Contains(raw, execution.PresentationNotice) {
		t.Fatalf("legacy preview: %s", raw)
	}
	rich := openTestChatStream(t, org, live, "?format=delta&presentation=openui-v1", read)
	event, raw := readSSEEvent(t, rich)
	if event != "snapshot" || !strings.Contains(raw, "root = Answer(") || !strings.Contains(raw, execution.OpenUIFormat) {
		t.Fatalf("rich preview: %s", raw)
	}
	publish("reply", `root = Answer("Reload", [])`)
	event, raw = readSSEEvent(t, rich)
	var delta struct{ Text string }
	if err := json.Unmarshal([]byte(raw), &delta); err != nil || event != "text-delta" || delta.Text != `"Reload", [])` {
		t.Fatalf("rich delta: %s %s", event, raw)
	}
}

func TestExplicitPlainPreviewReplacesPartialMarker(t *testing.T) {
	for _, suffix := range []string{"?format=delta", "?format=delta&presentation=openui-v1"} {
		org, id, lease := uuid.New(), uuid.New(), uuid.New()
		live := &execution.Live{}
		publish, end := live.Begin(org, id, lease)
		publish("reply", "text/pla")
		stream := openTestChatStream(t, org, live, suffix, func(context.Context) (execution.Snapshot, error) {
			return execution.Snapshot{ExecutionID: id, LeaseToken: lease, Status: execution.Running, ContentFormat: execution.OpenUIFormat}, nil
		})
		_, _ = readSSEEvent(t, stream)
		body := strings.Repeat("調査", 45)
		publish("reply", "text/plain\n\n"+body)
		event, raw := readSSEEvent(t, stream)
		end()
		if event != "snapshot" || !strings.Contains(raw, body) || strings.Contains(raw, execution.PresentationNotice) {
			t.Fatalf("plain replacement = %s %s", event, raw)
		}
	}
}

func TestChatStreamKeepsPreviewUntilCommitIsVisible(t *testing.T) {
	org, id, lease := uuid.New(), uuid.New(), uuid.New()
	live := &execution.Live{}
	publish, end := live.Begin(org, id, lease)
	defer end()
	publish("call", "preview")
	running := execution.Snapshot{ExecutionID: id, Status: execution.Running, LeaseToken: lease}
	committed := execution.Snapshot{
		ExecutionID: id,
		Status:      execution.Completed,
		Message:     &execution.CommittedMessage{Sequence: 2, Text: "committed"},
	}

	reads := 0
	scanner := openTestChatStream(t, org, live, "?format=delta", func(context.Context) (execution.Snapshot, error) {
		reads++
		switch reads {
		case 1:
			return running, nil
		case 2:
			// Commit landed after this read took its snapshot.
			end()
			return running, nil
		default:
			return committed, nil
		}
	})

	event, data := readSSEEvent(t, scanner)
	var first execution.Snapshot
	if err := json.Unmarshal([]byte(data), &first); err != nil || event != "snapshot" || first.DraftText != "preview" {
		t.Fatalf("initial event: %s %s", event, data)
	}
	event, data = readSSEEvent(t, scanner)
	var final execution.Snapshot
	if err := json.Unmarshal([]byte(data), &final); err != nil || event != "snapshot" ||
		final.Message == nil || final.Message.Text != "committed" || final.DraftText != "" {
		t.Fatalf("expected the committed snapshot after the preview, got %s %s", event, data)
	}
}

func TestSnapshotOnlyChatPublishesAtDurablePollingCadence(t *testing.T) {
	org, id, lease := uuid.New(), uuid.New(), uuid.New()
	live := &execution.Live{}
	publish, end := live.Begin(org, id, lease)
	defer end()
	publish("call", "initial")
	running := execution.Snapshot{ExecutionID: id, Status: execution.Running, LeaseToken: lease}

	reads := 0
	scanner := openTestChatStream(t, org, live, "", func(context.Context) (execution.Snapshot, error) {
		reads++
		if reads == 2 {
			publish("call", "initial intermediate latest")
		}
		return running, nil
	})
	_, initial := readSSEEvent(t, scanner)
	if !strings.Contains(initial, `"draftText":"initial"`) {
		t.Fatalf("initial snapshot: %s", initial)
	}
	publish("call", "initial intermediate")
	event, update := readSSEEvent(t, scanner)
	if event != "snapshot" || !strings.Contains(update, `"draftText":"initial intermediate latest"`) {
		t.Fatalf("snapshot-only stream sent a preview before the next durable read: %s %s", event, update)
	}
}

func openTestChatStream(t *testing.T, org uuid.UUID, live *execution.Live, query string,
	read func(context.Context) (execution.Snapshot, error),
) *bufio.Scanner {
	t.Helper()
	principal, err := authz.NewPrincipal(uuid.New(), uuid.New(), "Operator", "operator@example.test",
		authz.Membership{Organization: org, Role: authz.Admin})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(authz.WithPrincipal(r.Context(), principal))
		Stream(w, r, nil, func(*http.Request) (authz.Principal, error) { return principal, nil },
			authz.ConversationRead, true, live, read, func(w http.ResponseWriter, _ *http.Request, err error) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			})
	}))
	t.Cleanup(server.Close)
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Get(server.URL + query)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	return bufio.NewScanner(res.Body)
}

func readSSEEvent(t *testing.T, scanner *bufio.Scanner) (string, string) {
	t.Helper()
	var event string
	for scanner.Scan() {
		if value, ok := strings.CutPrefix(scanner.Text(), "event: "); ok {
			event = value
		}
		if data, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
			return event, data
		}
	}
	t.Fatalf("SSE ended: %v", scanner.Err())
	return "", ""
}
