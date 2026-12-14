package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

const draftFlushInterval = 250 * time.Millisecond

type executionDraft struct {
	persist     func(context.Context, string, string) error
	secretForms []string
	text        strings.Builder
	draftID     string
	savedText   *string // nil when a write's outcome is unknown and must be retried
	nextFlush   time.Time
	timer       *time.Timer
}

func (d *executionDraft) startModelCall(ctx context.Context, id string) {
	d.stopTimer()
	d.text.Reset()
	d.draftID = id
	d.savedText = nil
	d.flush(ctx)
}

func (d *executionDraft) appendText(ctx context.Context, delta string) {
	if d.persist == nil {
		return
	}
	d.text.WriteString(strings.ReplaceAll(delta, "\x00", ""))
	if d.timer != nil {
		return
	}
	if wait := time.Until(d.nextFlush); wait > 0 {
		d.timer = time.NewTimer(wait)
	} else {
		d.flush(ctx)
	}
}

func (d *executionDraft) flushReady() <-chan time.Time {
	if d.timer != nil {
		return d.timer.C
	}
	return nil
}

func (d *executionDraft) stopTimer() {
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
}

func (d *executionDraft) flush(ctx context.Context) {
	if d.persist == nil {
		return
	}
	text := safeDraftText(d.text.String(), d.secretForms)
	if d.savedText != nil && text == *d.savedText {
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := d.persist(writeCtx, text, d.draftID); err != nil {
		// An error can leave the result of a commit unknown.
		d.savedText = nil
		if errors.Is(err, storage.ErrAgentLeaseLost) || errors.Is(err, authz.ErrNotAMember) ||
			errors.Is(err, storage.ErrAgentToolRunUnavailable) {
			d.persist = nil
		} else if ctx.Err() == nil && d.timer == nil {
			d.timer = time.NewTimer(draftFlushInterval)
		}
		return
	}
	d.savedText = &text
	d.nextFlush = time.Now().Add(draftFlushInterval)
	if text == "" {
		d.nextFlush = time.Time{}
	}
}

func safeDraftText(raw string, secrets []string) string {
	// A trailing proper prefix may complete into a secret in the next delta.
	raw = redactModelSecret(raw, secrets)
	withhold := 0
	for _, value := range secrets {
		for length := min(len(value)-1, len(raw)); length > withhold; length-- {
			if strings.HasSuffix(raw, value[:length]) {
				withhold = length
				break
			}
		}
	}
	return raw[:len(raw)-withhold]
}

func redactModelSecret(text string, secrets []string) string {
	for _, value := range secrets {
		text = strings.ReplaceAll(text, value, "[redacted]")
	}
	return text
}

func modelSecretForms(secret string) []string {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return nil
	}
	quoted, _ := json.Marshal(secret)
	escaped := string(quoted[1 : len(quoted)-1])
	if escaped == secret {
		return []string{secret}
	}
	return []string{escaped, secret}
}
