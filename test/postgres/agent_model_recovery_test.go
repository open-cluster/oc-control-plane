package storage_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestInterruptedChatRefusesIncompatibleModel(t *testing.T) {
	database, org, _ := twoOrganizationsInOneDatabase(t)
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	principal := executionOwner(t, database, org)

	for _, test := range []struct {
		name, provider, model string
		legacy, unidentified  bool
		previousTurn          bool
	}{
		{name: "changed model", provider: "openai", model: "replacement"},
		{name: "changed provider", provider: "openrouter", model: "fixture"},
		{name: "unidentified checkpoint", provider: "openai", model: "fixture", legacy: true},
		{name: "both models unidentified", legacy: true, unidentified: true},
		{name: "unidentified model cannot inherit the previous identity", provider: "openai", model: "fixture", legacy: true, previousTurn: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			chat := openConversation(t, database, org, test.name)
			const input = "Read the fixture port."
			const previousQuestion = "Which subsystem is this?"
			const previousAnswer = "The checkout subsystem."
			admit := func(text string) storage.AgentExecution {
				t.Helper()
				work, err := database.AdmitAgentChat(ctx, principal, org, chat.ID, uuid.New(), conversation.NewMessage{Text: text})
				if err != nil {
					t.Fatal(err)
				}
				return work
			}

			var calls atomic.Int32
			started := make(chan struct{})
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				if test.previousTurn && bytes.Contains(body, []byte(previousQuestion)) && !bytes.Contains(body, []byte(input)) {
					w.Header().Set("Content-Type", "text/event-stream")
					writeAgentAnswer(w, previousAnswer)
					return
				}
				if calls.Add(1) == 1 {
					close(started)
					<-r.Context().Done()
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				writeAgentAnswer(w, "A different model should never answer this execution.")
			}))
			t.Cleanup(provider.Close)
			path := filepath.Join(t.TempDir(), "agent-recovery.json")
			writeFixture := func(modelProvider, modelName string, unidentified bool) {
				t.Helper()
				settings := map[string]any{
					"DSN": pool.Config().ConnString(), "Provider": provider.URL,
					"ModelProvider": modelProvider, "ModelName": modelName,
					"Unidentified": unidentified,
				}
				if !test.legacy {
					settings["DeploymentModel"] = "unrelated-deployment-model"
				}
				encoded, err := json.Marshal(settings)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, encoded, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			if test.previousTurn {
				writeFixture("openai", "fixture", false)
				previous := admit(previousQuestion)
				stop := startAgentRecoveryProcess(t, path)
				awaitAgentResult(t, ctx, pool, org, previous.ID, previousAnswer, &calls, 0)
				stop()
			}

			request := admit(input)
			writeFixture("openai", "fixture", test.legacy)
			stop := startAgentRecoveryProcess(t, path)
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("first execution never started a model request")
			}
			stop()

			expireAgentClaim(t, pool, org, request.ID)
			writeFixture(test.provider, test.model, test.unidentified)
			startAgentRecoveryProcess(t, path)
			for {
				var status execution.Status
				var published bool
				if err := pool.QueryRow(ctx, `SELECT status, reply_message_sequence IS NOT NULL FROM agent_execution
					WHERE org_id = $1 AND execution_id = $2`, org, request.ID).Scan(&status, &published); err != nil {
					t.Fatal(err)
				}
				if status == execution.Completed || status == execution.Failed {
					if status != execution.Failed || published || calls.Load() != 1 {
						t.Fatalf("incompatible checkpoint ended %s with assistant reply %t and %d model calls",
							status, published, calls.Load())
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("incompatible checkpoint never reached a terminal state")
				case <-time.After(30 * time.Millisecond):
				}
			}
		})
	}
}

func TestFreshChatAfterModelChangeKeepsPortableHistory(t *testing.T) {
	database, org, _ := twoOrganizationsInOneDatabase(t)
	pool, err := poolForTest(database, org)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	chat := openConversation(t, database, org, "Checkout history")
	owner := executionOwner(t, database, org)
	const firstQuestion = "Find the checkout port."
	const firstAnswer = "Checkout is on port 8443."
	const nextQuestion = "Which service was checked?"
	const nextAnswer = "Checkout was checked."

	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/probe" {
			_, _ = fmt.Fprint(w, "portable-tool-result-8443")
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		frame := func(choice string) {
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"reply\",\"model\":\"fixture\",\"object\":\"chat.completion.chunk\",\"created\":1,\"choices\":[%s]}\n\n", choice)
		}
		answer := func(text string) {
			frame(fmt.Sprintf(`{"index":0,"delta":{"content":%q},"finish_reason":"stop"}`, text))
		}

		switch calls.Add(1) {
		case 1:
			frame(`{"index":0,"delta":{"reasoning_details":[{"type":"reasoning.encrypted","data":"signed-for-first-model","format":"unknown","index":0,"id":"detail"}],"tool_calls":[{"index":0,"id":"probe-call","type":"function","function":{"name":"probe","arguments":"{}"}}]},"finish_reason":"tool_calls"}`)
		case 2:
			if !bytes.Contains(body, []byte("signed-for-first-model")) || !bytes.Contains(body, []byte("portable-tool-result-8443")) {
				t.Error("same-model Tool continuation lost its reasoning or result")
			}
			answer(firstAnswer)
		case 3:
			for _, want := range []string{firstQuestion, firstAnswer, nextQuestion, "portable-tool-result-8443",
				`"id":"probe-call"`, `"tool_call_id":"probe-call"`, `"model":"second-model"`} {
				if !bytes.Contains(body, []byte(want)) {
					t.Errorf("fresh turn lost portable history or used the wrong model: missing %q", want)
				}
			}
			if bytes.Contains(body, []byte("signed-for-first-model")) {
				t.Error("fresh turn forwarded the previous model's signed reasoning")
			}
			answer(nextAnswer)
		default:
			t.Error("unexpected model request")
		}
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer provider.Close()

	path := filepath.Join(t.TempDir(), "agent-recovery.json")
	runTurn := func(modelName, input, answer string, expectedCalls int32) {
		t.Helper()
		settings, err := json.Marshal(map[string]string{
			"DSN": pool.Config().ConnString(), "Provider": provider.URL,
			"ModelProvider": "openrouter", "ModelName": modelName,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, settings, 0o600); err != nil {
			t.Fatal(err)
		}
		work, err := database.AdmitAgentChat(ctx, owner, org, chat.ID, uuid.New(), conversation.NewMessage{Text: input})
		if err != nil {
			t.Fatal(err)
		}
		stop := startAgentRecoveryProcess(t, path)
		defer stop()
		awaitAgentResult(t, ctx, pool, org, work.ID, answer, &calls, expectedCalls)
	}
	runTurn("first-model", firstQuestion, firstAnswer, 2)
	runTurn("second-model", nextQuestion, nextAnswer, 3)
}
