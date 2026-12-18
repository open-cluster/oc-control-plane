package storage_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
	"github.com/open-cluster/oc-control-plane/internal/store/s3"
)

func TestAttachmentAdmission(t *testing.T) {
	db, org, other := twoOrganizationsInOneDatabase(t)
	ctx := t.Context()
	owner := executionOwner(t, db, org)
	outsider := ownerOf(t, other)
	chat := openConversation(t, db, org, "Logs")
	file := attachment.File{ID: uuid.New(), Name: "log.txt", MediaType: "text/plain", Size: 4}
	if err := db.UploadAttachment(ctx, owner, org, file, []byte("test")); err != nil {
		t.Fatal(err)
	}
	client := uuid.New()
	input := conversation.NewMessage{AttachmentIDs: []uuid.UUID{file.ID}}
	submit := func() (storage.AgentExecution, error) {
		return db.AdmitAgentChat(ctx, owner, org, chat.ID, client, input)
	}
	if err := db.RemoveAttachment(ctx, ownerOf(t, org), org, file.ID); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatalf("other uploader: %v", err)
	}
	if err := db.RemoveAttachment(ctx, outsider, other, file.ID); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatalf("foreign removal: %v", err)
	}
	input.AttachmentIDs = append(input.AttachmentIDs, uuid.New())
	if _, err := submit(); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatalf("partial match: %v", err)
	}
	input.AttachmentIDs = input.AttachmentIDs[:1]
	first, err := submit()
	if err != nil || first.MessageSequence != 1 {
		t.Fatalf("admission: %v %v", first, err)
	}
	if retry, err := submit(); err != nil || retry.ID != first.ID {
		t.Fatalf("retry: %v %v", retry, err)
	}
	input.AttachmentIDs = []uuid.UUID{uuid.New()}
	if _, err := submit(); !errors.Is(err, storage.ErrClientMessageConflict) {
		t.Fatalf("changed references: %v", err)
	}
	if err := db.RemoveAttachment(ctx, owner, org, file.ID); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatalf("submitted removal: %v", err)
	}
	if _, err := db.ClaimAgentExecution(ctx, org, first.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	followup := file
	followup.ID = uuid.New()
	if err := db.UploadAttachment(ctx, owner, org, followup, []byte("test")); err != nil {
		t.Fatal(err)
	}
	steeringID := uuid.New()
	steer := func(id uuid.UUID) (conversation.Message, error) {
		content := conversation.NewMessage{Text: "More logs", AttachmentIDs: []uuid.UUID{id}}
		return db.SteerChatExecution(ctx, owner, org, chat.ID, first.ID, steeringID, content)
	}
	if _, err := steer(file.ID); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatalf("reuse submitted file: %v", err)
	}
	message, err := steer(followup.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := steer(followup.ID); err != nil || retry.Sequence != message.Sequence || len(retry.Attachments) != 1 || retry.Attachments[0].ID != followup.ID {
		t.Fatalf("steering replay: %v", err)
	}
	if _, err := steer(file.ID); !errors.Is(err, conversation.ErrClientMessageConflict) {
		t.Fatalf("changed steering: %v", err)
	}
	if err := db.DeleteConversation(ctx, owner, org, chat.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.CleanupAttachments(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.DownloadAttachment(ctx, owner, org, file.ID); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatal("deleted attachment readable")
	}
}

func TestAttachmentStorageChanges(t *testing.T) {
	db, org, other := twoOrganizationsInOneDatabase(t)
	owner := executionOwner(t, db, org)
	ctx := t.Context()
	data := []byte("retained")
	local, err := attachment.New("events.log", data)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.UploadAttachment(ctx, owner, org, local, data); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_REGION", "auto")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	var fail atomic.Bool
	var deletes atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			deletes.Add(1)
		}
		if fail.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	}))
	defer endpoint.Close()
	objects, err := s3.New(ctx, "uploads", endpoint.URL)
	if err != nil {
		t.Fatal(err)
	}
	db.AttachmentStore = objects
	if _, body, err := db.DownloadAttachment(ctx, owner, org, local.ID); err != nil || !bytes.Equal(body, data) {
		t.Fatal("PostgreSQL upload lost after enabling S3")
	}
	if _, _, err := db.DownloadAttachment(ctx, ownerOf(t, other), other, local.ID); err == nil {
		t.Fatal("foreign read")
	}
	if _, _, err := db.DownloadAttachment(ctx, ownerOf(t, org), org, local.ID); err == nil {
		t.Fatal("other uploader read staged content")
	}
	remote := local
	remote.ID = uuid.New()
	if err = db.UploadAttachment(ctx, owner, org, remote, data); err != nil {
		t.Fatal(err)
	}
	db.AttachmentStore = nil
	if _, _, err := db.DownloadAttachment(ctx, owner, org, remote.ID); !errors.Is(err, attachment.ErrStorageUnavailable) {
		t.Fatalf("disabled object storage: %v", err)
	}
	db.AttachmentStore = objects
	if _, body, err := db.DownloadAttachment(ctx, owner, org, remote.ID); err != nil || !bytes.Equal(body, data) {
		t.Fatal("missing S3 content")
	}
	fail.Store(true)
	interrupted := local
	interrupted.ID = uuid.New()
	if err = db.UploadAttachment(ctx, owner, org, interrupted, data); err == nil {
		t.Fatal("failed upload succeeded")
	}
	chat := openConversation(t, db, org, "Failure")
	if _, err = db.AdmitAgentChat(ctx, owner, org, chat.ID, uuid.New(), conversation.NewMessage{AttachmentIDs: []uuid.UUID{interrupted.ID}}); !errors.Is(err, attachment.ErrUnavailable) {
		t.Fatalf("incomplete admission: %v", err)
	}
	if err = db.RemoveAttachment(ctx, owner, org, remote.ID); err != nil {
		t.Fatal(err)
	}
	pool, err := poolForTest(db, org)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("cleanup skips a locked attachment", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT attachment_id FROM attachment WHERE org_id=$1 AND attachment_id=$2 FOR UPDATE`, org, remote.ID); err != nil {
			t.Fatal(err)
		}
		cleanupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		before := deletes.Load()
		if err := db.CleanupAttachments(cleanupCtx); err != nil || deletes.Load() != before {
			t.Fatalf("cleanup touched locked attachment: deletes=%d err=%v", deletes.Load()-before, err)
		}
	})
	if _, err = pool.Exec(ctx, `UPDATE attachment SET expires_at=now()-interval '1 hour' WHERE org_id=$1`, org); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.DownloadAttachment(ctx, owner, org, local.ID); err == nil {
		t.Fatal("expired upload accessible before cleanup")
	}
	if _, err = pool.Exec(ctx, `INSERT INTO attachment(org_id, attachment_id, uploader_id, filename,media_type,size_bytes,content,ready,expires_at)
 SELECT $1,gen_random_uuid(),$2,'log','text/plain',1,'x',true,now()-interval '1 minute' FROM generate_series(1,205)`, org, owner.UserID()); err != nil {
		t.Fatal(err)
	}
	if err = db.CleanupAttachments(ctx); err == nil {
		t.Fatal("ignored failed deletion")
	}
	checkRemaining := func(want int) {
		t.Helper()
		var got int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM attachment WHERE org_id=$1`, org).Scan(&got); err != nil || got != want {
			t.Fatalf("remaining %d, want %d: %v", got, want, err)
		}
	}
	checkRemaining(2)
	fail.Store(false)
	db.AttachmentStore, err = s3.New(ctx, "other", endpoint.URL)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.CleanupAttachments(ctx); err == nil {
		t.Fatal("misdirected bucket deletion")
	}
	checkRemaining(2)
	db.AttachmentStore = objects
	if err = db.CleanupAttachments(ctx); err != nil {
		t.Fatal(err)
	}
	checkRemaining(0)
}
