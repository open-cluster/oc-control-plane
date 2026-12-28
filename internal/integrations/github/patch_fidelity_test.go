package github

import (
	"strings"
	"testing"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
)

func TestChangedFileKeepsCompletePatch(t *testing.T) {
	patch := strings.Repeat("+ enabled = true\n", 200) + "- allow = false"
	files, truncated := renderChangedFiles([]ChangedFile{{Path: "policy.yaml", Patch: patch}})
	if truncated || files[0].Patch != patch {
		t.Fatal("missing final patch hunk")
	}
}

func TestOversizedPatchPreservesFileIdentity(t *testing.T) {
	files, _ := renderChangedFiles([]ChangedFile{{Path: "deploy.yaml", Status: "added", Patch: strings.Repeat("x", 300<<10)}})
	run := investigation.ToolRun{Content: map[string]any{"files": files}, Outcome: investigation.RunSucceeded}
	investigation.PrepareToolObservation(&run)
	for _, text := range []string{*run.ObservationText, investigation.ProjectToolObservation(*run.ObservationText, 50000)} {
		if !strings.Contains(text, "deploy.yaml") || !strings.Contains(text, "patchOmitted") {
			t.Fatalf("file metadata missing, bytes=%d", len(text))
		}
	}
}
