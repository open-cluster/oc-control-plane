package controlplane

import (
	"net/http"
	"strings"
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"
)

func TestLargeChatInputReachesModelAndContinuesFromCheckpoint(t *testing.T) {
	prompts := make(chan []*message.Msg, 4)
	plane, _ := agentPlane(t, concludingModel{prompts: prompts})
	id, _ := plane.openConversation(t, "large Chat input", "")
	path := "/conversations/" + id + "/messages"
	if status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path,
		map[string]string{"clientMessageId": uuid.NewString(), "text": "invalid\x00message"}); status != http.StatusBadRequest {
		t.Fatalf("admitting Chat Message containing NUL = %d: %s", status, body)
	}
	request := strings.Repeat("界", 9000)
	for index, text := range []string{request, "Continue from that request."} {
		status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+path,
			map[string]string{"clientMessageId": uuid.NewString(), "text": text})
		if status != http.StatusAccepted {
			t.Fatalf("admitting Chat Message = %d: %s", status, body)
		}
		awaitChatMessages(t, plane, path, 2*(index+1))
		var rendered strings.Builder
		select {
		case prompt := <-prompts:
			for _, msg := range prompt {
				if content := msg.GetTextContent("\n"); content != nil {
					rendered.WriteString(*content)
				}
			}
		default:
			t.Fatal("accepted Chat Message did not reach the model")
		}
		if !strings.Contains(rendered.String(), request) || !strings.Contains(rendered.String(), text) {
			t.Fatal("Chat prompt lost the complete request or follow-up")
		}
		if index == 1 && strings.Count(rendered.String(), "No cause established.") != 1 {
			t.Fatal("follow-up did not restore exactly one committed Chat reply")
		}
	}
}
