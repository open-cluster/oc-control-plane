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
		{"redacted rewrite", "call-1", "[redacted] again", 0, execution.Running, ""},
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
	defer res.Body.Close()
	scanner := bufio.NewScanner(res.Body)
	readEvent := func() (string, string) {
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
	event, data := readEvent()
	var initial execution.Snapshot
	if err := json.Unmarshal([]byte(data), &initial); err != nil || event != "snapshot" || initial.DraftText != "initial" {
		t.Fatalf("initial event: %s %s", event, data)
	}
	text := "initial"
	const chunks = 25
	for range chunks {
		text += "x"
		publish("first", text)
		event, data = readEvent()
		var delta struct{ Text string }
		if err := json.Unmarshal([]byte(data), &delta); err != nil || event != "text-delta" || delta.Text != "x" {
			t.Fatalf("delta event: %s %s", event, data)
		}
	}
	if reads.Load() >= chunks {
		t.Fatalf("live updates made %d durable reads for %d chunks", reads.Load(), chunks)
	}
	publish("second", text+"x")
	event, data = readEvent()
	var reset execution.Snapshot
	if err := json.Unmarshal([]byte(data), &reset); err != nil || event != "snapshot" || reset.DraftText != text+"x" {
		t.Fatalf("reset event: %s %s", event, data)
	}
	state.Store(&execution.Snapshot{ExecutionID: id, Status: execution.Completed, Message: &execution.CommittedMessage{Sequence: 2, Text: "committed"}})
	end()
	event, data = readEvent()
	var final execution.Snapshot
	if err := json.Unmarshal([]byte(data), &final); err != nil || event != "snapshot" || final.Status != execution.Completed || final.Message == nil || final.Message.Text != "committed" || final.DraftText != "" {
		t.Fatalf("terminal event: %s %s", event, data)
	}
}
