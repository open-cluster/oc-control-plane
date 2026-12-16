package controlplane

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
)

func TestStageAndRemoveAttachment(t *testing.T) {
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
		cfg.S3Endpoint = objects.URL
		cfg.S3Bucket = "private"
		cfg.S3Region = "auto"
		cfg.S3AccessKey = "fixture"
		cfg.S3SecretKey = "fixture"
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
	var file conversation.Attachment
	decodeInto(t, result, &file)
	if file.Name != "events.log" || file.Size != int64(len(content)) || strings.Contains(result, "private") || strings.Contains(result, "objectKey") {
		t.Fatal(result)
	}
	call(http.MethodDelete, endpoint+"/"+file.ID.String(), nil, http.StatusNoContent)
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
}
