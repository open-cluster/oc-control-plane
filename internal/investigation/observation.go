package investigation

import (
	"bytes"
	"encoding/json"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/audit"
)

func toolRedactor(credentials []string) *strings.Replacer {
	var secrets []string
	for _, credential := range credentials {
		if credential == "" {
			continue
		}
		secrets = append(secrets, credential)
		encoded, _ := json.Marshal(credential)
		secrets = append(secrets, string(encoded[1:len(encoded)-1]))
	}
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	pairs := make([]string, 0, len(secrets)*2)
	for _, secret := range secrets {
		pairs = append(pairs, secret, "[redacted]")
	}
	return strings.NewReplacer(pairs...)
}

// RedactToolInput prepares the Tool Run input for durable admission.
func RedactToolInput(run *ToolRun, credentials ...string) {
	replace := toolRedactor(credentials)
	if run.Arguments != nil {
		run.Arguments = redactToolValue(run.Arguments, replace).(map[string]any)
	}
	run.Tool = replace.Replace(run.Tool)
	run.Purpose = replace.Replace(run.Purpose)
}

func redactToolValue(value any, replace *strings.Replacer) any {
	switch typed := value.(type) {
	case map[string]any:
		safe := make(map[string]any, len(typed))
		for key, child := range typed {
			if !audit.NamesACredential(key) {
				safe[replace.Replace(key)] = redactToolValue(child, replace)
			}
		}
		return safe
	case []any:
		safe := make([]any, len(typed))
		for index, child := range typed {
			safe[index] = redactToolValue(child, replace)
		}
		return safe
	case string:
		return replace.Replace(typed)
	case json.Number:
		if text := replace.Replace(typed.String()); text != typed.String() {
			return text
		}
		return typed
	default:
		return value
	}
}

// MaxToolObservationBytes aligns retention with Prometheus, Loki and Tempo result bounds.
const MaxToolObservationBytes = 256 << 10

type observationWindow struct {
	From  string `json:"from"`
	Until string `json:"until"`
}

type toolObservation struct {
	ToolRunID        uuid.UUID          `json:"toolRunId"`
	Summary          string             `json:"summary,omitempty"`
	Error            string             `json:"error,omitempty"`
	Sources          []string           `json:"sources,omitempty"`
	Window           *observationWindow `json:"window,omitempty"`
	Truncated        bool               `json:"truncated,omitempty"`
	RetentionClipped bool               `json:"retentionClipped,omitempty"`
	ModelClipped     bool               `json:"modelClipped,omitempty"`
	Content          json.RawMessage    `json:"content,omitempty"`
}

// PrepareToolObservation encodes the same sanitized result for retention and model input.
func PrepareToolObservation(run *ToolRun, credentials ...string) {
	replace := toolRedactor(credentials)
	run.Summary = replace.Replace(run.Summary)
	run.Error = replace.Replace(run.Error)
	if len(credentials) > 0 {
		run.Sources = append([]string(nil), run.Sources...)
		for index, source := range run.Sources {
			run.Sources[index] = replace.Replace(source)
		}
	}
	if run.WindowApplied == nil {
		run.WindowApplied = new(bool)
	}
	observation := toolObservation{
		ToolRunID: run.ID,
		Summary:   run.Summary,
		Error:     run.Error,
		Sources:   run.Sources,
		Truncated: run.Truncated,
	}
	if *run.WindowApplied {
		observation.Window = &observationWindow{
			From:  run.WindowFrom.UTC().Format(time.RFC3339),
			Until: run.WindowUntil.UTC().Format(time.RFC3339),
		}
	}
	if run.Outcome != RunFailed && run.Content != nil {
		content, err := sanitizeObservationContent(run.Content, replace)
		observation.Content = content
		observation.ModelClipped = err != nil
	}
	observation.RetentionClipped = observation.ModelClipped
	text, clipped := encodeObservation(observation, MaxToolObservationBytes, true)
	run.ObservationText = &text
	run.ModelClipped = clipped
	run.Content = nil
}

func sanitizeObservationContent(content any, replace *strings.Replacer) (json.RawMessage, error) {
	encoded, err := json.Marshal(content)
	if err != nil {
		return nil, err
	}
	// Integrations return typed records. Normalize once before redacting their
	// string values and keys so replacement cannot change JSON syntax or numbers.
	var value any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(redactToolValue(value, replace))
}

// ProjectToolObservation keeps the retained observation intact when a model
// needs fewer records. The input is always the redacted PrepareToolObservation result.
func ProjectToolObservation(retained string, byteBudget int) string {
	var observation toolObservation
	if err := json.Unmarshal([]byte(retained), &observation); err != nil {
		return `{"modelClipped":true}`
	}
	text, _ := encodeObservation(observation, byteBudget, false)
	return text
}

func encodeObservation(observation toolObservation, limit int, retain bool) (string, bool) {
	// Content contains only JSON encoded by this package.
	encoded, _ := json.Marshal(observation)
	if len(encoded) <= limit {
		return string(encoded), observation.ModelClipped
	}

	content := observation.Content
	observation.Content = nil
	observation.ModelClipped = true
	observation.RetentionClipped = observation.RetentionClipped || retain
	encoded, _ = json.Marshal(observation)
	if len(encoded) > limit {
		// The complete Sources remain available in the Tool Run metadata.
		observation.Sources = nil
		encoded, _ = json.Marshal(observation)
		if len(encoded) > limit {
			// Full metadata is available separately on the Tool Run.
			observation.Summary, observation.Error = "", ""
			encoded, _ = json.Marshal(observation)
		}
	}
	budget := limit - len(encoded) - len(",\"content\":")
	observation.Content = fitObservationContent(content, budget, maxRecordWrappers)
	encoded, _ = json.Marshal(observation)
	return string(encoded), true
}

// Relay nests its record list inside a result object and a capability object.
const maxRecordWrappers = 2

func fitObservationContent(content json.RawMessage, budget, wrappers int) json.RawMessage {
	if len(content) <= budget {
		return content
	}
	if len(content) == 0 || budget < 2 {
		return nil
	}
	switch content[0] {
	case '"':
		return fitObservationText(content, budget)
	case '[':
		return fitObservationRecords(content, budget)
	case '{':
		if wrappers > 0 {
			return fitObservationObject(content, budget, wrappers-1)
		}
	}
	return nil
}

func fitObservationObject(content json.RawMessage, budget, wrappers int) json.RawMessage {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(content, &fields); err != nil {
		return nil
	}
	var field string
	var largest json.RawMessage
	for name, value := range fields {
		if len(value) == 0 || (value[0] != '[' && value[0] != '{' && value[0] != '"') {
			continue
		}
		if len(value) > len(largest) || (len(value) == len(largest) && name < field) {
			field, largest = name, value
		}
	}
	if largest == nil {
		return nil
	}

	delete(fields, field)
	base, _ := json.Marshal(fields)
	if len(base) > budget {
		return nil
	}
	name, _ := json.Marshal(field)
	remaining := budget - len(base) - len(name) - 1
	if len(fields) > 0 {
		remaining--
	}
	if fitted := fitObservationContent(largest, remaining, wrappers); fitted != nil {
		fields[field] = fitted
		base, _ = json.Marshal(fields)
	}
	return base
}

func fitObservationText(content json.RawMessage, budget int) json.RawMessage {
	const gap = "… [omitted] …"
	if budget < 2+len(gap) {
		return nil
	}
	// Walk the JSON string once, cutting only between complete escapes or runes.
	left := 1 + (budget-2-len(gap))/2
	right := len(content) - (budget - len(gap) - left)
	head, tail := 1, len(content)-1
	for i := 1; i < len(content)-1; {
		if i <= left {
			head = i
		}
		if i >= right {
			tail = i
			break
		}
		if content[i] == '\\' {
			if content[i+1] == 'u' {
				i += 6
			} else {
				i += 2
			}
		} else {
			_, size := utf8.DecodeRune(content[i:])
			i += size
		}
	}
	result := make(json.RawMessage, 0, budget)
	result = append(result, content[:head]...)
	result = append(result, gap...)
	return append(result, content[tail:]...)
}

func fitObservationRecords(content json.RawMessage, budget int) json.RawMessage {
	var records []json.RawMessage
	if err := json.Unmarshal(content, &records); err != nil || len(records) == 0 {
		return nil
	}
	// Reserve the latest complete record before spending the rest on the prefix.
	last := records[len(records)-1]
	kept := records[:0]
	remaining := budget - 2
	tail := len(last) <= remaining
	if tail {
		remaining -= len(last)
	}
	for _, record := range records[:len(records)-1] {
		size := len(record)
		if len(kept) > 0 || tail {
			size++
		}
		if size > remaining {
			continue
		}
		kept = append(kept, record)
		remaining -= size
	}
	if tail {
		kept = append(kept, last)
	}
	if len(kept) == 0 {
		return nil
	}
	encoded, _ := json.Marshal(kept)
	return encoded
}
