package storage_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestAttachmentAdmission(t *testing.T) {
	db, org, other := twoOrganizationsInOneDatabase(t)
	ctx := t.Context()
	owner := executionOwner(t, db, org)
	outsider := ownerOf(t, other)
	chat := openConversation(t, db, org, "Logs")
	file := conversation.Attachment{ID: uuid.New(), Name: "log.txt", MediaType: "text/plain", Size: 4}
	if err := db.StageAttachment(ctx, owner, org, file); err != nil {
		t.Fatal(err)
	}
	client := uuid.New()
	input := conversation.NewMessage{AttachmentIDs: []uuid.UUID{file.ID}}
	submit := func() (storage.AgentExecution, error) {
		return db.AdmitAgentChat(ctx, owner, org, chat.ID, client, input)
	}
	if _, err := submit(); !errors.Is(err, conversation.ErrAttachment) {
		t.Fatalf("unfinished: %v", err)
	}
	if err := db.CompleteAttachment(ctx, owner, org, file.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.RemoveAttachment(ctx, ownerOf(t, org), org, file.ID); !errors.Is(err, conversation.ErrAttachment) {
		t.Fatalf("other uploader: %v", err)
	}
	if err := db.RemoveAttachment(ctx, outsider, other, file.ID); !errors.Is(err, conversation.ErrAttachment) {
		t.Fatalf("foreign removal: %v", err)
	}
	input.AttachmentIDs = append(input.AttachmentIDs, uuid.New())
	if _, err := submit(); !errors.Is(err, conversation.ErrAttachment) {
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
	if err := db.RemoveAttachment(ctx, owner, org, file.ID); !errors.Is(err, conversation.ErrAttachment) {
		t.Fatalf("submitted removal: %v", err)
	}
	if _, err := db.ClaimAgentExecution(ctx, org, first.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	followup := file
	followup.ID = uuid.New()
	if err := db.StageAttachment(ctx, owner, org, followup); err != nil {
		t.Fatal(err)
	}
	if err := db.CompleteAttachment(ctx, owner, org, followup.ID); err != nil {
		t.Fatal(err)
	}
	steeringID := uuid.New()
	steer := func(id uuid.UUID) (conversation.Message, error) {
		return db.SteerChatExecution(ctx, owner, org, chat.ID, first.ID, steeringID, conversation.NewMessage{Text: "More logs", AttachmentIDs: []uuid.UUID{id}})
	}
	if _, err := steer(file.ID); !errors.Is(err, conversation.ErrAttachment) {
		t.Fatalf("reuse submitted file: %v", err)
	}
	message, err := steer(followup.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := steer(followup.ID); err != nil || retry.Sequence != message.Sequence {
		t.Fatalf("steering replay: %v", err)
	}
	if _, err := steer(file.ID); !errors.Is(err, conversation.ErrClientMessageConflict) {
		t.Fatalf("changed steering: %v", err)
	}
	if err := db.DeleteConversation(ctx, owner, org, chat.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.CleanupAttachments(ctx, func(context.Context, uuid.UUID, uuid.UUID) error { return errors.New("store unavailable") }); err == nil {
		t.Fatal("ignored failed deletion")
	}
	removed := map[uuid.UUID]bool{}
	err = db.CleanupAttachments(ctx, func(_ context.Context, tenant, id uuid.UUID) error {
		if tenant != org {
			t.Fatal("wrong object")
		}
		removed[id] = true
		return nil
	})
	if err != nil || !removed[file.ID] || !removed[followup.ID] {
		t.Fatalf("cleanup: %v %v", removed, err)
	}
}
