package sse

import (
	"testing"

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
