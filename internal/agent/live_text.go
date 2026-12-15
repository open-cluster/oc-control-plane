package agent

import (
	"encoding/json"
	"strings"
)

// liveText projects the current model call without retaining an event log.
type liveText struct {
	publish func(string, string)
	secrets []string
	call    string
	pending string
	text    strings.Builder
}

func (p *liveText) start(id string) {
	if p.publish == nil {
		return
	}
	p.call = id
	p.text.Reset()
	p.pending = ""
	p.publish(id, "")
}

func (p *liveText) append(delta string) {
	if p.publish == nil {
		return
	}
	raw := redactModelSecret(p.pending+strings.ReplaceAll(delta, "\x00", ""), p.secrets)
	safe := safeTextPrefix(raw, p.secrets)
	p.pending = raw[len(safe):]
	if safe != "" {
		p.text.WriteString(safe)
		p.publish(p.call, p.text.String())
	}
}

func safeTextPrefix(raw string, secrets []string) string {
	// A trailing proper prefix may complete into a secret in the next delta.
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
