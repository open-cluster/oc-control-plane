package slack

import (
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/seal"
)

type terminalPreviewReplies struct {
	Replies
	snapshot    execution.Snapshot
	integration integrations.Integration
	releases    int
	completed   bool
}

func (r *terminalPreviewReplies) SlackReplySnapshot(context.Context, uuid.UUID, Reply) (execution.Snapshot, error) {
	return r.snapshot, nil
}

func (r *terminalPreviewReplies) Integration(context.Context, uuid.UUID, uuid.UUID) (integrations.Integration, error) {
	return r.integration, nil
}

func (*terminalPreviewReplies) RecordCredentialUnseal(context.Context, uuid.UUID, uuid.UUID, string) error {
	return nil
}

func (*terminalPreviewReplies) AdvanceSlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, []byte) error {
	return nil
}

func (r *terminalPreviewReplies) ReleaseSlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, time.Time) error {
	r.releases++
	return nil
}

func (r *terminalPreviewReplies) CompleteSlackReply(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error {
	r.completed = true
	return nil
}

func TestSlackKeepsExistingPreviewUntilTerminalSnapshot(t *testing.T) {
	org, id, lease, integrationID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	sealer, err := seal.New(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	credential, err := sealer.Seal("xoxb-fixture", integrations.CredentialBinding(integrationID))
	if err != nil {
		t.Fatal(err)
	}
	replies := &terminalPreviewReplies{
		snapshot: execution.Snapshot{ExecutionID: id, Status: execution.Running, LeaseToken: lease},
		integration: integrations.Integration{
			ID:               integrationID,
			Status:           integrations.StatusVerified,
			CredentialSealed: credential,
			Installation:     &integrations.Installation{Key: integrations.InstallationKey{"workspace"}},
		},
	}
	fake := newFakeSlack(t)
	texts := make(chan string, 2)
	fake.answers["chat.update"] = func(w http.ResponseWriter, r *http.Request) {
		texts <- r.FormValue("text")
		_, _ = io.WriteString(w, `{"ok":true,"ts":"1.2"}`)
	}
	live := &execution.Live{}
	publish, finish := live.Begin(org, id, lease)
	publish("call", "A preview.")
	digest := sha256.Sum256([]byte("Working on this reply…\n\nA preview."))
	reply := Reply{Organization: org, ID: id, ClaimToken: uuid.New(), Integration: integrationID,
		Channel: "channel", MessageTS: "1.2", LeaseExpiresAt: time.Now().Add(time.Minute), DeliveredDigest: digest[:]}
	worker := Worker{Replies: replies, Live: live, Client: NewClient(fake.URL), Sealer: sealer}
	finish()

	worker.answer(testContext(t), reply)
	if len(texts) != 0 || replies.releases != 1 {
		t.Fatalf("preview handoff sent %d updates with %d releases", len(texts), replies.releases)
	}

	replies.snapshot = execution.Snapshot{
		ExecutionID: id,
		Status:      execution.Completed,
		Message:     &execution.CommittedMessage{Sequence: 2, Text: "The committed answer."},
	}
	worker.answer(testContext(t), reply)
	if len(texts) != 1 || <-texts != "The committed answer." || !replies.completed {
		t.Fatal("Slack did not complete delivery with the committed answer")
	}
}
