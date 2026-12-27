package controlplane

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

const logContent = "checkout failed 界"

func attachmentChat(t *testing.T, read http.HandlerFunc, prompts chan<- []*message.Msg) (*integrationPlane, string, string) {
	t.Helper()
	t.Setenv("AWS_REGION", "auto")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	objects := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			read(w, r)
		}
	}))
	t.Cleanup(objects.Close)
	addr := freeAddress(t)
	running := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.HTTPListenAddress = addr
		cfg.S3Endpoint = objects.URL
		cfg.S3Bucket = "private"
	}, app.Options{Model: concludingModel{prompts: prompts}})
	plane := &integrationPlane{controlPlane: running, api: addr, intake: addr}
	file := uploadChatFile(t, plane, "events.log", []byte(logContent))
	base := plane.base(surfaceOrg) + "/conversations"
	_, body := plane.call(t, http.MethodPost, base, map[string]string{"title": "Recovery"})
	var opened struct{ ID string }
	decodeInto(t, body, &opened)
	path := base + "/" + opened.ID
	status, body := plane.call(t, http.MethodPost, path+"/messages", map[string]any{
		"clientMessageId": uuid.NewString(),
		"attachmentIds":   []uuid.UUID{file.ID},
	})
	if status != http.StatusAccepted {
		t.Fatalf("send %d: %s", status, body)
	}
	var accepted struct{ ExecutionID string }
	decodeInto(t, body, &accepted)
	return plane, "/conversations/" + opened.ID, path + "/executions/" + accepted.ExecutionID
}

func TestCompletedChatPublishesWithoutReadingObjectsAgain(t *testing.T) {
	var reads atomic.Int32
	plane, path, _ := attachmentChat(t, func(w http.ResponseWriter, _ *http.Request) {
		// A transient outage before inference and a persistent one after it.
		if reads.Add(1) != 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, logContent)
	}, nil)
	awaitChatMessages(t, plane, path+"/messages", 2)
	if reads.Load() != 2 {
		t.Fatalf("expected only the initial read and its retry, got %d reads", reads.Load())
	}
}

func TestDownloadReportsUnavailableStorage(t *testing.T) {
	plane, _, _ := attachmentChat(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}, nil)
	file := uploadChatFile(t, plane, "private.log", []byte(logContent))
	status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/attachments/"+file.ID.String(), nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("storage permission failure = %d: %s", status, body)
	}
}

func TestMissingAttachmentIsNotRetried(t *testing.T) {
	var reads atomic.Int32
	plane, _, execution := attachmentChat(t, func(w http.ResponseWriter, _ *http.Request) {
		reads.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}, nil)
	_, body := plane.call(t, http.MethodGet, execution+"/events", nil)
	snapshots := assertSerializedSnapshots(t, body)
	last := snapshots[len(snapshots)-1]
	if last["status"] != "failed" || last["reason"] != "attachment_unavailable" || reads.Load() != 1 {
		t.Fatalf("outcome after %d reads: %s", reads.Load(), body)
	}
}

func TestFailedChatRestoresAvailableAttachmentOnFollowup(t *testing.T) {
	prompts := make(chan []*message.Msg, 4)
	var reads atomic.Int32
	plane, path, _ := attachmentChat(t, func(w http.ResponseWriter, _ *http.Request) {
		if reads.Add(1) == 1 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, logContent)
	}, prompts)
	_, _ = plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path+"/messages", map[string]string{
		"clientMessageId": uuid.NewString(),
		"text":            "Review the original file",
	})
	awaitChatMessages(t, plane, path+"/messages", 3)
	for len(prompts) > 0 {
		prompt := <-prompts
		encoded, err := json.Marshal(prompt)
		if err == nil && strings.Contains(string(encoded), logContent) {
			return
		}
	}
	t.Fatal("follow-up lost restored attachment")
}

func TestPersistentAttachmentOutageReleasesQueuedTurn(t *testing.T) {
	var reads atomic.Int32
	plane, path, execution := attachmentChat(t, func(w http.ResponseWriter, _ *http.Request) {
		reads.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}, nil)
	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path+"/messages", map[string]string{
		"clientMessageId": uuid.NewString(),
		"text":            "Check a different service",
	})
	if status != http.StatusAccepted {
		t.Fatalf("queue %d: %s", status, body)
	}
	awaitChatMessages(t, plane, path+"/messages", 3)
	_, body = plane.call(t, http.MethodGet, execution, nil)
	var snapshot struct{ Status, Reason string }
	decodeInto(t, body, &snapshot)
	// Three attempts for the failed turn, then one historical read by the next turn.
	if snapshot.Status != "failed" || snapshot.Reason != "attachment_storage_unavailable" || reads.Load() != 4 {
		t.Fatalf("outcome after %d reads: %s", reads.Load(), body)
	}
}
