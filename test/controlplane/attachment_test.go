package controlplane

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/attachment"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

func TestStageAndRemoveAttachment(t *testing.T) {
	for _, backend := range []string{"postgres", "s3"} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv("AWS_REGION", "auto")
			t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
			const content = "private log line 界"
			deleted := make(chan string, 2)
			objects := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					deleted <- r.URL.Path
				}
				if r.Method == http.MethodPut {
					data, err := io.ReadAll(r.Body)
					if err != nil || string(data) != content || strings.Contains(r.URL.Path, "events.log") {
						t.Error("unexpected object upload")
					}
				}
			}))
			defer objects.Close()
			addr := freeAddress(t)
			p := startControlPlaneRunning(t, func(cfg *config.Config) {
				cfg.HTTPListenAddress = addr
				if backend == "postgres" {
					return
				}
				cfg.S3Endpoint = objects.URL
				cfg.S3Bucket = "private"

			}, app.Options{})
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			part, err := form.CreateFormFile("file", "events.log")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.WriteString(part, content); err != nil {
				t.Fatal(err)
			}
			if err = form.Close(); err != nil {
				t.Fatal(err)
			}
			endpoint := "http://" + addr + "/api/v1/attachments"
			call := func(method, url string, payload io.Reader, want int) string {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), method, url, payload)
				if err != nil {
					t.Fatal(err)
				}
				req.AddCookie(&http.Cookie{Name: session.CookieName, Value: p.sessionCookie})
				req.Header.Set("Origin", "http://"+addr)
				req.Header.Set("Content-Type", form.FormDataContentType())
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = resp.Body.Close() }()
				data, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != want {
					t.Fatalf("%s: %d %s %v", method, resp.StatusCode, data, err)
				}
				return string(data)
			}
			result := call(http.MethodPost, endpoint, &body, http.StatusCreated)
			var file attachment.File
			decodeInto(t, result, &file)
			if file.Name != "events.log" || file.Size != int64(len(content)) || strings.Contains(result, "private") || strings.Contains(result, "objectKey") {
				t.Fatal(result)
			}
			url := endpoint + "/" + file.ID.String()
			if backend == "postgres" && call(http.MethodGet, url, nil, http.StatusOK) != content {
				t.Fatal("attachment download mismatch")
			}
			call(http.MethodDelete, url, nil, http.StatusNoContent)
			call(http.MethodGet, url, nil, http.StatusNotFound)
			if backend == "postgres" {
				return
			}
			conn, err := pgx.Connect(t.Context(), p.databaseDSN)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close(t.Context()) }()
			if _, err = conn.Exec(t.Context(), `INSERT INTO river_job (kind,args,max_attempts) VALUES ('attachment_cleanup','{}',1)`); err != nil {
				t.Fatal(err)
			}
			select {
			case path := <-deleted:
				if !strings.HasSuffix(path, "/"+file.ID.String()) {
					t.Fatalf("deleted unexpected object %s", path)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("River did not delete the removed upload")
			}
		})
	}
}

func TestChatAttachmentRecovery(t *testing.T) {
	prompts := make(chan []*message.Msg, 4)
	plane, _ := agentPlane(t, concludingModel{prompts: prompts})
	base := plane.base(surfaceOrg)
	const text = "log-marker-123 界"
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	imageData := buf.Bytes()
	encoded := base64.StdEncoding.EncodeToString(imageData)
	logFile := uploadChatFile(t, plane, "events.log", []byte(strings.Repeat(text, 2000)))
	screenshot := uploadChatFile(t, plane, "status.png", imageData)
	status, body := plane.call(t, http.MethodPost, base+"/projects", map[string]string{"name": "Checkout"})
	if status != http.StatusCreated {
		t.Fatal(body)
	}
	var project struct{ ID string }
	decodeInto(t, body, &project)
	_, body = plane.call(t, http.MethodPost, base+"/conversations", map[string]string{"title": "Review logs", "projectId": project.ID})
	var opened struct{ ID string }
	decodeInto(t, body, &opened)
	path := "/conversations/" + opened.ID + "/messages"
	for i, input := range []map[string]any{
		{"clientMessageId": uuid.NewString(), "attachmentIds": []uuid.UUID{logFile.ID, screenshot.ID}},
		{"clientMessageId": uuid.NewString(), "text": "Review again"},
	} {
		status, body := plane.call(t, http.MethodPost, base+path, input)
		if status != http.StatusAccepted {
			t.Fatalf("submit %d: %s", status, body)
		}
		awaitChatMessages(t, plane, path, 2*(i+1))
		if i == 0 {
			var accepted struct{ ExecutionID string }
			decodeInto(t, body, &accepted)
			if status, body := plane.call(t, http.MethodDelete, base+"/projects/"+project.ID, nil); status != http.StatusNoContent {
				t.Fatalf("delete Project = %d: %s", status, body)
			}
			if status, body := plane.call(t, http.MethodGet, base+"/conversations/"+opened.ID+"/executions/"+accepted.ExecutionID, nil); status != http.StatusOK {
				t.Fatalf("execution after Project deletion = %d: %s", status, body)
			}
		}
		select {
		case prompt := <-prompts:
			data, err := json.Marshal(prompt)
			if err != nil || !bytes.Contains(data, []byte(text)) || !bytes.Contains(data, []byte(encoded)) {
				t.Fatalf("turn %d lost file content", i)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("no inference")
		}
	}
	_, history := plane.call(t, http.MethodGet, base+path, nil)
	if !strings.Contains(history, logFile.ID.String()) || strings.Contains(history, text) || strings.Contains(history, encoded) {
		t.Fatal("history did not contain metadata alone")
	}
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	var state string
	if err = conn.QueryRow(t.Context(), `SELECT state::text FROM agent_checkpoint WHERE org_id=$1 AND conversation_id=$2 AND committed`, surfaceOrg, opened.ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(state, text) || strings.Contains(state, encoded) || !strings.Contains(state, logFile.ID.String()) {
		t.Fatalf("unexpected checkpoint, %d bytes", len(state))
	}
	t.Logf("attachment bytes %d, checkpoint bytes %d", logFile.Size+screenshot.Size, len(state))
}

func uploadChatFile(t *testing.T, plane *integrationPlane, name string, data []byte) attachment.File {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreateFormFile("file", name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = part.Write(data); err != nil {
		t.Fatal(err)
	}
	if err = form.Close(); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, plane.base(surfaceOrg)+"/attachments", &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", "http://"+plane.api)
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.AddCookie(&http.Cookie{Name: session.CookieName, Value: plane.sessionCookie})
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var file attachment.File
	if err = json.NewDecoder(resp.Body).Decode(&file); err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("upload %d %v", resp.StatusCode, err)
	}
	return file
}
