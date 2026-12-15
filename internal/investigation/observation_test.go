package investigation

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestToolObservationRetainsCompleteRedactedRecords(t *testing.T) {
	const secret = "12345678901234567890"
	line := strings.Repeat("x", 20<<10)
	run := ToolRun{
		ID: uuid.New(), Tool: "read_logs", Outcome: RunSucceeded,
		WindowApplied: new(true), WindowFrom: time.Unix(100, 0).UTC(), WindowUntil: time.Unix(200, 0).UTC(),
		Sources: []string{"checkout/" + secret}, Truncated: true,
		Content: map[string]any{"kubernetes_container_logs_v1": map[string]any{
			"returned_line_count": 4,
			"lines": []map[string]any{
				{"line": line + " " + secret, "apiKey": "private value", "field": json.Number(secret)},
				{"line": line},
				{"line": line},
				{"line": line + " omitted record"},
			},
		}},
	}
	PrepareToolObservation(&run, secret)
	if run.ObservationText == nil {
		t.Fatal("missing Tool Run observation")
	}
	var got struct {
		ToolRunID               uuid.UUID
		Truncated, ModelClipped bool
		Sources                 []string
		Window                  struct{ From, Until string }
		Content                 struct {
			Logs struct {
				Returned int `json:"returned_line_count"`
				Lines    []map[string]any
			} `json:"kubernetes_container_logs_v1"`
		}
	}
	if err := json.Unmarshal([]byte(*run.ObservationText), &got); err != nil {
		t.Fatalf("observation is not valid JSON: %v", err)
	}
	if got.ToolRunID != run.ID || !got.Truncated || !got.ModelClipped || !run.ModelClipped {
		t.Fatalf("invalid provenance or truncation: ID=%v source=%t model=%t", got.ToolRunID, got.Truncated, got.ModelClipped)
	}
	if len(got.Sources) != 1 || got.Sources[0] != "checkout/[redacted]" ||
		got.Window.From != "1970-01-01T00:01:40Z" || got.Window.Until != "1970-01-01T00:03:20Z" {
		t.Fatalf("invalid sources or window: %+v %+v", got.Sources, got.Window)
	}
	logs := got.Content.Logs
	if logs.Returned != 4 || len(logs.Lines) != 3 || logs.Lines[0]["line"] != line+" [redacted]" ||
		logs.Lines[0]["field"] != "[redacted]" || len(logs.Lines[0]) != 2 || logs.Lines[2]["line"] != line {
		t.Fatalf("expected three complete sanitized log records, got %d", len(logs.Lines))
	}
	if len(*run.ObservationText) > 64<<10 {
		t.Fatal("observation exceeds its PostgreSQL column bound")
	}
}

func TestToolObservationKeepsValidUTF8FromAnOversizedTextFile(t *testing.T) {
	text := strings.Repeat("界<\\\n", 10240)
	run := ToolRun{
		ID: uuid.New(), Tool: "github_read_file", Outcome: RunSucceeded,
		Content: map[string]string{"path": "deploy.yaml", "ref": "main", "content": text},
	}
	PrepareToolObservation(&run)
	if run.ObservationText == nil || !run.ModelClipped {
		t.Fatal("expected an explicitly clipped observation")
	}
	var got struct{ Content map[string]string }
	if err := json.Unmarshal([]byte(*run.ObservationText), &got); err != nil {
		t.Fatal(err)
	}
	prefix := got.Content["content"]
	if got.Content["path"] != "deploy.yaml" || prefix == "" || prefix == text || !strings.HasPrefix(text, prefix) {
		t.Fatalf("expected the file path and a valid content prefix, got %d text bytes", len(prefix))
	}
}
