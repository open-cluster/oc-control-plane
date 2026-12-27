package controlplane

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/execution"
)

func TestChatTextStreamsThroughProxyBeforeCommit(t *testing.T) {
	const secret = "streaming-canary-provider-key"
	const private = "private-provider-reasoning"
	const chunks = 120
	const chunkSize = 80
	start := make(chan struct{})
	tail := make(chan struct{})
	finish := make(chan struct{})
	first := make(chan time.Time, 1)
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if call := calls.Add(1); call == 2 {
			body, err := io.ReadAll(r.Body)
			if err != nil || strings.Contains(string(body), secret) ||
				strings.Count(string(body), "Visible preview [redacted]") != 1 {
				t.Error("the follow-up model request did not contain exactly one redacted assistant answer")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"id\":\"follow-up\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"The reply was retained.\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			return
		} else if call != 1 {
			t.Error("reconnecting repeated the provider call")
			http.Error(w, "unexpected model call", http.StatusBadRequest)
			return
		}
		select {
		case <-start:
		case <-r.Context().Done():
			return
		case <-t.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		writeChunk := func(content, reasoning, finish string) {
			_, _ = fmt.Fprintf(w, `data: {"id":"reply","model":"fixture","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{"content":%q,"reasoning":%q},"finish_reason":%s}]}`+"\n\n",
				content, reasoning, finish)
			_ = http.NewResponseController(w).Flush()
		}
		first <- time.Now()
		writeChunk("Visible preview "+secret[:16], private, "null")
		select {
		case <-tail:
		case <-r.Context().Done():
			return
		case <-t.Context().Done():
			return
		}
		writeChunk(secret[16:]+" ", "", "null")
		for range chunks {
			select {
			case <-r.Context().Done():
				return
			case <-t.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
				writeChunk(strings.Repeat("界", chunkSize), "", "null")
			}
		}
		select {
		case <-finish:
		case <-r.Context().Done():
			return
		case <-t.Context().Done():
			return
		}
		writeChunk(".", "", `"stop"`)
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(provider.Close)

	address := freeAddress(t)
	var dsn string
	running := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = address
		cfg.ModelProvider, cfg.ModelName, cfg.ModelAPIKey = "openrouter", "fixture", secret
		dsn = cfg.DatabaseDSN
	}, app.Options{ModelBaseURL: provider.URL})
	plane := &integrationPlane{controlPlane: running, api: address, intake: address}
	reconnect := plane
	proxied := *plane
	proxied.api = startEventProxy(t, address)
	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/conversations", map[string]string{"title": "Streaming"})
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	if status != http.StatusCreated {
		t.Fatalf("create Chat = %d: %s", status, body)
	}
	proxied.sessionCookie = plane.sessionCookie
	status, body = plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/conversations/"+chat.ID+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "Show the state of checkout"})
	var accepted struct{ EventsURL string }
	decodeInto(t, body, &accepted)
	if status != http.StatusAccepted || accepted.EventsURL == "" {
		t.Fatalf("accept Chat = %d: %s", status, body)
	}
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	// A recovering worker may have a different provider key.
	if _, err := conn.Exec(t.Context(), `ALTER TABLE agent_checkpoint ADD CONSTRAINT safe_terminal
		CHECK (NOT (state->'middleware_context' ? 'opencluster.completed_reply')
		       OR position('streaming-canary-provider-key' in state::text) = 0)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(t.Context(), "CREATE EXTENSION pg_stat_statements"); err != nil {
		t.Fatal(err)
	}

	response := openSnapshotStream(t, &proxied, accepted.EventsURL+"?format=delta")
	defer func() { _ = response.Body.Close() }()
	if got := response.Header.Get("Cache-Control"); got != "no-store, no-transform" {
		t.Fatalf("stream cache control = %q; transforming proxies can buffer execution updates", got)
	}
	close(start)
	scanner := bufio.NewScanner(response.Body)
	var current execution.Snapshot
	var deltas int
	readSnapshot := func(scanner *bufio.Scanner) (execution.Snapshot, bool) {
		t.Helper()
		event := ""
		for scanner.Scan() {
			if name, ok := strings.CutPrefix(scanner.Text(), "event: "); ok {
				event = name
				continue
			}
			data, ok := strings.CutPrefix(scanner.Text(), "data: ")
			if !ok {
				continue
			}
			if strings.Contains(data, secret[:16]) || strings.Contains(data, private) {
				t.Fatal("a snapshot exposed the model key or private reasoning")
			}
			if event == "text-delta" {
				var delta struct{ ExecutionID, Text string }
				if err := json.Unmarshal([]byte(data), &delta); err != nil {
					t.Fatal(err)
				}
				if current.ExecutionID.String() != delta.ExecutionID || delta.Text == "" {
					t.Fatal("delta did not follow an authorized snapshot")
				}
				current.DraftText += delta.Text
				deltas++
				return current, true
			}
			var snapshot execution.Snapshot
			if err := json.Unmarshal([]byte(data), &snapshot); err != nil {
				t.Fatal(err)
			}
			current = snapshot
			return snapshot, true
		}
		return execution.Snapshot{}, false
	}
	for {
		snapshot, open := readSnapshot(scanner)
		if !open || snapshot.Terminal() {
			t.Fatalf("stream ended before provisional text: %v", scanner.Err())
		}
		if snapshot.DraftText == "Visible preview " {
			break
		}
	}
	latency := time.Since(<-first)
	if latency > 1500*time.Millisecond {
		t.Errorf("first provisional text through the proxy took %s", latency)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	reconnected := openSnapshotStream(t, reconnect, accepted.EventsURL+"?format=delta")
	defer func() { _ = reconnected.Body.Close() }()
	scanner = bufio.NewScanner(reconnected.Body)
	current = execution.Snapshot{}
	if snapshot, open := readSnapshot(scanner); !open || snapshot.DraftText != "Visible preview " || snapshot.Message != nil {
		t.Fatal("reconnect lost the current draft or published the Message before commit")
	}
	close(tail)
	var final execution.Snapshot
	for snapshot, open := readSnapshot(scanner); open; snapshot, open = readSnapshot(scanner) {
		final = snapshot
		if snapshot.Terminal() {
			break
		}
		if utf8.RuneCountInString(snapshot.DraftText) > 8192 {
			close(finish)
			break
		}
	}
	if final.Terminal() || utf8.RuneCountInString(final.DraftText) <= 8192 || deltas == 0 {
		t.Fatalf("expected a long provisional reply delivered incrementally, got %d characters and %d deltas", utf8.RuneCountInString(final.DraftText), deltas)
	}
	for snapshot, open := readSnapshot(scanner); open; snapshot, open = readSnapshot(scanner) {
		final = snapshot
	}
	want := "Visible preview [redacted] " + strings.Repeat("界", chunks*chunkSize) + "."
	if final.Status != "completed" || final.DraftText != "" || final.Message == nil ||
		final.Message.Sequence != 2 || final.Message.Text != want || scanner.Err() != nil {
		t.Fatalf("invalid terminal Chat snapshot: status=%s, committed=%v, error=%v", final.Status, final.Message != nil, scanner.Err())
	}
	var writes, reads int
	err = conn.QueryRow(t.Context(), `
		SELECT coalesce(sum(calls) FILTER (WHERE query ILIKE '%UPDATE agent_execution%SET draft_text%'), 0),
		       coalesce(sum(calls) FILTER (WHERE query LIKE '%SELECT e.execution_id, c.conversation_id,%activity.tools%'), 0)
		  FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&writes, &reads)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("first text through proxy in %s, %d draft writes and %d snapshot reads for %d trailing deltas",
		latency, writes, reads, chunks)
	if writes != 0 || reads < 2 || reads > 12 {
		t.Fatalf("expected no provisional writes and bounded snapshot reads, got %d writes and %d reads", writes, reads)
	}
	if calls.Load() != 1 {
		t.Fatal("reconnect requested a second native reply")
	}
	status, body = plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/conversations/"+chat.ID+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": "Confirm the retained reply"})
	decodeInto(t, body, &accepted)
	if status != http.StatusAccepted {
		t.Fatalf("accept follow-up = %d: %s", status, body)
	}
	followUp := openSnapshotStream(t, reconnect, accepted.EventsURL+"?format=delta")
	defer func() { _ = followUp.Body.Close() }()
	scanner = bufio.NewScanner(followUp.Body)
	for snapshot, open := readSnapshot(scanner); open; snapshot, open = readSnapshot(scanner) {
		final = snapshot
	}
	if final.Status != "completed" || final.Message == nil || final.Message.Text != "The reply was retained." ||
		calls.Load() != 2 || scanner.Err() != nil {
		t.Fatalf("native continuation did not complete: %+v, %v", final, scanner.Err())
	}
}
