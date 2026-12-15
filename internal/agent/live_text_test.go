package agent

import (
	"strings"
	"testing"
)

func TestLiveTextRedactsAcrossEveryChunkBoundary(t *testing.T) {
	for _, secret := range []string{"provider-key-secret", "token-with-\"quotes", "secret-秘密"} {
		for _, form := range modelSecretForms(secret) {
			for i := 1; i < len(form); i++ {
				t.Run(form[:i], func(t *testing.T) {
					var visible, call string
					projection := liveText{
						secrets: modelSecretForms(secret),
						publish: func(id, text string) { call, visible = id, text },
					}
					projection.start("first")
					projection.append("visible " + form[:i])
					if visible != "visible " {
						t.Fatalf("published a secret prefix: %q", visible)
					}
					projection.append(form[i:] + " continued")
					if visible != "visible [redacted] continued" {
						t.Fatalf("published unexpected text: %q", visible)
					}
					projection.start("second")
					long := strings.Repeat("界", 9000)
					projection.append(long)
					if visible != long || call != "second" {
						t.Fatal("long replacement was truncated or not reset")
					}
				})
			}
		}
	}
}
