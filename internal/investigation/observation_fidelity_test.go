package investigation

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestObservationPreservesDiagnosticDetails(t *testing.T) {
	const secret = "private-key"
	detail := strings.Repeat("Δ <warning>\n", 200) + "cause=clock-skew " + secret
	run := ToolRun{ID: uuid.New(), Purpose: detail, Summary: detail, Error: detail, Outcome: RunFailed}
	RedactToolInput(&run, secret)
	PrepareToolObservation(&run, secret)
	want := strings.ReplaceAll(detail, secret, "[redacted]")
	var got struct{ Summary, Error string }
	if err := json.Unmarshal([]byte(*run.ObservationText), &got); err != nil {
		t.Fatal(err)
	}
	if run.Purpose != want || got.Summary != want || got.Error != want || run.ModelClipped {
		t.Fatalf("lost diagnostic detail. bytes purpose=%d summary=%d error=%d want=%d", len(run.Purpose), len(got.Summary), len(got.Error), len(want))
	}
}
