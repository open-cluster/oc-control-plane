package slack

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fakeSlack struct {
	*httptest.Server
	calls   map[string]*atomic.Int64
	answers map[string]func(writer http.ResponseWriter, request *http.Request)
}

func newFakeSlack(t *testing.T) *fakeSlack {
	t.Helper()

	fake := &fakeSlack{
		calls:   map[string]*atomic.Int64{},
		answers: map[string]func(http.ResponseWriter, *http.Request){},
	}
	fake.Server = httptest.NewServer(http.HandlerFunc(
		func(writer http.ResponseWriter, request *http.Request) {
			method := strings.TrimPrefix(request.URL.Path, "/")
			counter, counted := fake.calls[method]
			if !counted {
				counter = &atomic.Int64{}
				fake.calls[method] = counter
			}
			counter.Add(1)

			answer, known := fake.answers[method]
			if !known {
				t.Errorf("the fake was asked for %q and has no answer for it", method)
				writer.WriteHeader(http.StatusNotFound)
				return
			}
			answer(writer, request)
		}))
	t.Cleanup(fake.Close)
	return fake
}

func (f *fakeSlack) answer(method string, body string) {
	f.answers[method] = func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(body))
	}
}

func (f *fakeSlack) called(method string) int64 {
	counter, counted := f.calls[method]
	if !counted {
		return 0
	}
	return counter.Load()
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestLongReplyFitsOneSlackMessage(t *testing.T) {
	text := strings.Repeat("<&>λ", 2048)
	fake := newFakeSlack(t)
	fake.answers["chat.postMessage"] = func(writer http.ResponseWriter, request *http.Request) {
		if err := request.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if request.PostForm.Has("text") || request.PostFormValue("mrkdwn") != "false" {
			t.Error("the provider should build accessible text from the plain-text blocks")
		}
		var blocks []struct {
			Text struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"text"`
		}
		if err := json.Unmarshal([]byte(request.PostFormValue("blocks")), &blocks); err != nil {
			t.Errorf("read Slack blocks: %v", err)
		}
		var rendered strings.Builder
		for _, block := range blocks {
			if block.Text.Type != "plain_text" || len([]rune(block.Text.Text)) > 3000 {
				t.Error("reply block exceeds Slack's plain text section contract")
			}
			rendered.WriteString(block.Text.Text)
		}
		if rendered.String() != text {
			t.Error("Slack did not receive all of the committed reply")
		}
		_, _ = io.WriteString(writer, `{"ok":true,"ts":"2.1"}`)
	}
	if _, err := NewClient(fake.URL).PostReply(testContext(t), "fixture", "C1", "1.1", text, ""); err != nil {
		t.Fatal(err)
	}
}

func TestReplyBeyondSlackBlockLimitReportsOmission(t *testing.T) {
	text := strings.Repeat("x", 51*3000)
	form, err := replyForm(text, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	var blocks []block
	if err := json.Unmarshal([]byte(form.Get("blocks")), &blocks); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 50 || blocks[49].Type != "actions" {
		t.Fatalf("Slack reply used %d blocks without preserving the actions at the end", len(blocks))
	}
	if blocks[48].Text == nil || !strings.Contains(blocks[48].Text.Text, "exceeds Slack's message size") {
		t.Fatal("the reply omitted text without explaining its limit")
	}
}

func TestAuthTestReturnsIdentityAndScopes(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["auth.test"] = func(writer http.ResponseWriter, request *http.Request) {
		if got := request.Header.Get("Authorization"); got != "Bearer xoxb-under-test" {
			t.Errorf("auth.test was called with authorization %q", got)
		}
		writer.Header().Set("X-OAuth-Scopes", "channels:read,channels:history")
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"team":"Acme","user":"opencluster-bot",
			"team_id":"T123","user_id":"U456"}`))
	}

	identity, err := NewClient(fake.URL).AuthTest(testContext(t), "xoxb-under-test")
	if err != nil {
		t.Fatalf("auth.test: %v", err)
	}
	if identity.Workspace != "Acme" || identity.Bot != "opencluster-bot" {
		t.Errorf("identity = %+v", identity)
	}
	if len(identity.Scopes) != 2 || identity.Scopes[0] != "channels:read" ||
		identity.Scopes[1] != "channels:history" {
		t.Errorf("scopes = %v, want the two the header granted", identity.Scopes)
	}
}

func TestARefusedTokenIsATypedAnswerNotATransportError(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answer("auth.test", `{"ok":false,"error":"invalid_auth"}`)

	_, err := NewClient(fake.URL).AuthTest(testContext(t), "xoxb-revoked")
	var refusal *APIError
	if !errors.As(err, &refusal) {
		t.Fatalf("a Slack refusal must surface as an APIError, got %v", err)
	}
	if refusal.Code != "invalid_auth" {
		t.Errorf("refusal code = %q", refusal.Code)
	}
}

func TestRateLimitingHonoursRetryAfterOnce(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["auth.test"] = func(writer http.ResponseWriter, _ *http.Request) {
		if fake.called("auth.test") == 1 {
			writer.Header().Set("Retry-After", "1")
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"team":"Acme","user":"bot"}`))
	}

	started := time.Now()
	_, err := NewClient(fake.URL).AuthTest(testContext(t), "xoxb-under-test")
	if err != nil {
		t.Fatalf("a rate-limited read must succeed on the retry: %v", err)
	}
	if fake.called("auth.test") != 2 {
		t.Errorf("auth.test was called %d times, want exactly one retry", fake.called("auth.test"))
	}
	if time.Since(started) < time.Second {
		t.Error("the retry did not wait the Retry-After the vendor asked for")
	}
}

func TestRateLimitingRetriesOnlyOnce(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["auth.test"] = func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Retry-After", "1")
		writer.WriteHeader(http.StatusTooManyRequests)
	}

	_, err := NewClient(fake.URL).AuthTest(testContext(t), "xoxb-under-test")
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("persistent rate limiting must surface as ErrRateLimited, got %v", err)
	}
	if fake.called("auth.test") != 2 {
		t.Errorf("auth.test was called %d times; one retry is the whole allowance",
			fake.called("auth.test"))
	}
}

func TestRateLimitingRefusesAWaitThatCannotFitTheBudget(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["auth.test"] = func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Retry-After", "3600")
		writer.WriteHeader(http.StatusTooManyRequests)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	started := time.Now()
	_, err := NewClient(fake.URL).AuthTest(ctx, "xoxb-under-test")
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}
	if time.Since(started) > time.Second {
		t.Error("the client slept towards a wait that could never fit the context budget")
	}
	if fake.called("auth.test") != 1 {
		t.Errorf("auth.test was called %d times; a wait past the deadline must not be attempted",
			fake.called("auth.test"))
	}
}

func TestAWaitPastTheCapIsRefusedEvenWithoutADeadline(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["auth.test"] = func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Retry-After", "86400")
		writer.WriteHeader(http.StatusTooManyRequests)
	}

	started := time.Now()
	_, err := NewClient(fake.URL).AuthTest(context.Background(), "xoxb-under-test")
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}
	if time.Since(started) > time.Second {
		t.Error("a caller with no deadline was parked on the vendor's say-so")
	}
	if fake.called("auth.test") != 1 {
		t.Errorf("auth.test was called %d times; a day-long wait is not worth taking",
			fake.called("auth.test"))
	}
}

func TestChannelsAreListedBoundedWithTruncationFlagged(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["conversations.list"] = func(writer http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		if query.Get("limit") != "2" {
			t.Errorf("conversations.list was asked for limit %q, want the caller's own bound",
				query.Get("limit"))
		}
		if query.Get("exclude_archived") != "true" {
			t.Error("archived channels were not excluded; an investigation reads live rooms")
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,
			"channels":[
				{"id":"C1","name":"incidents","topic":{"value":"live incident chat"},
				 "purpose":{"value":"where alerts land"},"num_members":41},
				{"id":"C2","name":"payments-alerts","topic":{"value":""},
				 "purpose":{"value":""},"num_members":7}],
			"response_metadata":{"next_cursor":"dGVhbTpDMDM"}}`))
	}

	listed, err := NewClient(fake.URL).Channels(testContext(t), "xoxb-under-test", 2, "")
	if err != nil {
		t.Fatalf("listing channels: %v", err)
	}
	if len(listed.Channels) != 2 || listed.Channels[0].Name != "incidents" {
		t.Errorf("channels = %+v", listed.Channels)
	}
	if listed.Channels[0].Topic != "live incident chat" {
		t.Errorf("topic = %q; channel selection reads topics", listed.Channels[0].Topic)
	}
	if listed.NextCursor != "dGVhbTpDMDM" {
		t.Errorf("cursor = %q; a further cursor means the listing is incomplete, and the "+
			"caller walks by it", listed.NextCursor)
	}
}

func TestChannelsCarryTheCursorTheWalkContinuesFrom(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["conversations.list"] = func(writer http.ResponseWriter, request *http.Request) {
		if got := request.URL.Query().Get("cursor"); got != "dGVhbTpDMDM" {
			t.Errorf("cursor = %q, want the one the previous page returned", got)
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"channels":[]}`))
	}

	if _, err := NewClient(fake.URL).Channels(
		testContext(t), "xoxb-under-test", 2, "dGVhbTpDMDM"); err != nil {
		t.Fatalf("listing channels: %v", err)
	}
}

func TestHistoryIsBoundedToTheAskedWindow(t *testing.T) {
	t.Parallel()

	oldest := time.Date(2026, 1, 2, 15, 0, 0, 0, time.UTC)
	latest := oldest.Add(30 * time.Minute)

	fake := newFakeSlack(t)
	fake.answers["conversations.history"] = func(writer http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		if query.Get("channel") != "C1" {
			t.Errorf("channel = %q", query.Get("channel"))
		}
		if query.Get("inclusive") != "true" || query.Get("oldest") != "1767366000.000000" || query.Get("latest") != "1767367799.999999" {
			t.Errorf("window = [%s, %s]; the incident's own window must bound the read",
				query.Get("oldest"), query.Get("latest"))
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"has_more":true,
			"messages":[
				{"ts":"1767366100.000200","user":"U1","text":"deploy finished",
				 "thread_ts":"","reply_count":0},
				{"ts":"1767366200.000200","user":"U2","text":"seeing 500s","reply_count":3,
				 "thread_ts":"1767366200.000200"}]}`))
	}

	messages, err := NewClient(fake.URL).History(testContext(t), "xoxb-under-test", HistoryQuery{
		Channel: "C1", Oldest: oldest, Latest: latest, Limit: 50,
	})
	if err != nil {
		t.Fatalf("reading history: %v", err)
	}
	if len(messages.Messages) != 2 || messages.Messages[1].ReplyCount != 3 {
		t.Errorf("messages = %+v", messages.Messages)
	}
	if !messages.Truncated {
		t.Error("has_more means the window holds more than the bound; that must be flagged")
	}
}

func TestRepliesWalkToTheThreadsNewestTail(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["conversations.replies"] = func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("cursor") == "" {
			_, _ = writer.Write([]byte(`{"ok":true,"has_more":true,
				"messages":[{"ts":"1","user":"U1","text":"parent"},
				            {"ts":"2","user":"U2","text":"first"},
				            {"ts":"3","user":"U1","text":"second"}],
				"response_metadata":{"next_cursor":"page-two"}}`))
			return
		}
		_, _ = writer.Write([]byte(`{"ok":true,"has_more":false,
			"messages":[{"ts":"4","user":"U2","text":"fourth"},
			            {"ts":"5","user":"U1","text":"the conclusion"}]}`))
	}

	tail, err := NewClient(fake.URL).Replies(testContext(t), "xoxb-under-test", RepliesQuery{
		Channel: "C1", ThreadTS: "1", Limit: 2,
	})
	if err != nil {
		t.Fatalf("reading replies: %v", err)
	}
	if len(tail.Messages) != 2 || tail.Messages[0].TS != "4" || tail.Messages[1].TS != "5" {
		t.Fatalf("the tail must hold the newest messages in order: %+v", tail.Messages)
	}
	if tail.Walked != 5 || !tail.WalkEnded {
		t.Errorf("walked=%d ended=%v; the walk saw the whole thread", tail.Walked, tail.WalkEnded)
	}
}

func TestRepliesStopAtThePageCapAndSaySo(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answer("conversations.replies", `{"ok":true,"has_more":true,
		"messages":[{"ts":"1","user":"U1","text":"more"}],
		"response_metadata":{"next_cursor":"again"}}`)

	tail, err := NewClient(fake.URL).Replies(testContext(t), "xoxb-under-test", RepliesQuery{
		Channel: "C1", ThreadTS: "1", Limit: 5,
	})
	if err != nil {
		t.Fatalf("reading replies: %v", err)
	}
	if tail.WalkEnded {
		t.Error("a walk the cap stopped must not claim the thread's end")
	}
	if tail.Walked != maxThreadPages {
		t.Errorf("walked = %d, want one message per page for %d pages", tail.Walked, maxThreadPages)
	}
}

func TestSearchCarriesTheQueryAndFlagsTheRemainder(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["search.messages"] = func(writer http.ResponseWriter, request *http.Request) {
		if got := request.URL.Query().Get("query"); got != "payments timeout" {
			t.Errorf("query = %q", got)
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"messages":{
			"total": 231,
			"matches":[{"ts":"1767366100.000200","username":"kai","text":"payments timeout again",
			            "channel":{"id":"C1","name":"incidents"}}]}}`))
	}

	found, err := NewClient(fake.URL).Search(testContext(t), "xoxb-under-test", SearchQuery{
		Query: "payments timeout", Count: 1,
	})
	if err != nil {
		t.Fatalf("searching: %v", err)
	}
	if len(found.Matches) != 1 || found.Matches[0].Channel != "incidents" {
		t.Errorf("matches = %+v", found.Matches)
	}
	if !found.Truncated {
		t.Error("231 matches behind a bound of 1 is a truncated answer, and must say so")
	}
}

func TestAnOversizedAnswerIsRefusedNotSwallowed(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["conversations.history"] = func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"messages":[{"ts":"1","text":"`))
		filler := strings.Repeat("a", 64<<10)
		for written := 0; written < maxResponseBytes; written += len(filler) {
			_, _ = writer.Write([]byte(filler))
		}
		_, _ = writer.Write([]byte(`"}]}`))
	}

	_, err := NewClient(fake.URL).History(testContext(t), "xoxb-under-test", HistoryQuery{
		Channel: "C1", Limit: 1,
	})
	if err == nil {
		t.Fatal("an answer past the response ceiling must be refused")
	}
}

func TestRequestsCarryTheBearerTokenAndNoQueryToken(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answers["conversations.list"] = func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("token") != "" {
			t.Error("the token travelled in the query string, where proxies and logs can read it")
		}
		if !strings.HasPrefix(request.Header.Get("Authorization"), "Bearer ") {
			t.Error("no bearer authorization header")
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true,"channels":[]}`))
	}

	if _, err := NewClient(fake.URL).Channels(testContext(t), "xoxb-under-test", 10, ""); err != nil {
		t.Fatalf("listing channels: %v", err)
	}
}

func TestTheDefaultBaseURLIsTheVendors(t *testing.T) {
	t.Parallel()

	client := NewClient("")
	if client.baseURL != "https://slack.com/api" {
		t.Errorf("default base URL = %q", client.baseURL)
	}
}

func TestAnEnvelopeRefusalWithoutACodeIsStillARefusal(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answer("auth.test", `{"ok":false}`)

	_, err := NewClient(fake.URL).AuthTest(testContext(t), "xoxb-under-test")
	var refusal *APIError
	if !errors.As(err, &refusal) {
		t.Fatalf("want an APIError, got %v", err)
	}
	if refusal.Code == "" {
		t.Error("a refusal with no code must still name one for the operator")
	}
}

func TestFakeSpeaksJSON(t *testing.T) {
	t.Parallel()

	fake := newFakeSlack(t)
	fake.answer("auth.test", `{"ok":true,"team":"Acme","user":"bot"}`)

	response, err := http.Get(fake.URL + "/auth.test")
	if err != nil {
		t.Fatalf("reaching the fake: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	var decoded map[string]any
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		t.Fatalf("the fake's answer is not JSON: %v", err)
	}
}
