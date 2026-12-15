package conversation

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDecodeChatRequestBody(t *testing.T) {
	longText := strings.Repeat("界", 9000)
	const prefix = `{"text":"`
	const suffix = `"}`
	valid := prefix + longText + suffix
	atLimit := prefix + strings.Repeat("x", maxRequestBytes-len(prefix)-len(suffix)) + suffix

	for _, tc := range []struct {
		name string
		body string
		text string
		err  string
	}{
		{name: "long Unicode text", body: valid, text: longText},
		{name: "exact byte limit", body: atLimit, text: strings.Repeat("x", maxRequestBytes-len(prefix)-len(suffix))},
		{name: "trailing whitespace", body: valid + "\n", text: longText},
		{name: "oversized text", body: prefix + strings.Repeat("x", maxRequestBytes) + suffix, err: "exceeds 32768 bytes"},
		{name: "oversized trailing whitespace", body: valid + strings.Repeat(" ", maxRequestBytes), err: "exceeds 32768 bytes"},
		{name: "second JSON value", body: valid + "{}", err: "not what this operation accepts"},
		{name: "trailing invalid content", body: valid + "x", err: "not what this operation accepts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			response := httptest.NewRecorder()
			var input struct {
				Text string `json:"text"`
			}
			ok := (Handlers{}).decode(response, request, &input)
			if tc.err == "" {
				if !ok || input.Text != tc.text {
					t.Fatal("valid Chat request was not decoded in full")
				}
				return
			}
			if ok || response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), tc.err) {
				t.Fatalf("invalid Chat request: accepted=%v, status=%d, body=%s", ok, response.Code, response.Body.String())
			}
		})
	}
}
