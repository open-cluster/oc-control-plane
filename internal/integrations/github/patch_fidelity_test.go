package github

import (
	"strings"
	"testing"
)

func TestChangedFileKeepsCompletePatch(t *testing.T) {
	patch := strings.Repeat("+ enabled = true\n", 200) + "- allow = false"
	files, truncated := renderChangedFiles([]ChangedFile{{Path: "policy.yaml", Patch: patch}})
	if truncated || files[0].Patch != patch {
		t.Fatal("missing final patch hunk")
	}
}
