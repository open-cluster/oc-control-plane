package slack

import (
	"context"
	"errors"
	"net/url"
	"strings"
)

const (
	methodStopStream  = "chat.stopStream"
	methodPostMessage = "chat.postMessage"
	methodUpdate      = "chat.update"
)

var unavailableCodes = map[string]bool{
	"unknown_method":         true,
	"method_not_supported":   true,
	"method_deprecated":      true,
	"missing_scope":          true,
	"not_allowed_token_type": true,
}

type Stream struct {
	Channel string
	Thread  string
	TS      string
	Native  bool
}

func (s Stream) Held() bool { return s.TS != "" }

func (c *Client) PostReply(ctx context.Context, token string, reply Stream, text string) (string, error) {
	posted, err := c.write(ctx, token, methodPostMessage, url.Values{
		"channel":      {reply.Channel},
		"thread_ts":    {reply.Thread},
		"text":         {plainReplyText(text)},
		"unfurl_links": {"false"},
		"unfurl_media": {"false"},
	})
	if err != nil {
		return "", err
	}
	if posted.TS == "" {
		return "", errors.New("slack did not provide a reply timestamp")
	}
	return posted.TS, nil
}

func (c *Client) UpdateReply(
	ctx context.Context, token string, stream Stream, text string,
) error {
	_, err := c.write(ctx, token, methodUpdate, url.Values{
		"channel": {stream.Channel},
		"ts":      {stream.TS},
		"text":    {plainReplyText(text)},
		"blocks":  {"[]"},
	})
	return err
}

func (c *Client) StopStream(ctx context.Context, token string, stream Stream) error {
	if !stream.Native {
		return nil
	}
	_, err := c.write(ctx, token, methodStopStream, url.Values{
		"channel": {stream.Channel},
		"ts":      {stream.TS},
	})
	var refusal *APIError
	if isUnavailable(err) || (errors.As(err, &refusal) && refusal.Code == "message_not_in_streaming_state") {
		return nil
	}
	return err
}

func postDefinitelyRejected(err error) bool {
	if errors.Is(err, ErrRateLimited) {
		return true
	}
	var refusal *APIError
	if !errors.As(err, &refusal) {
		return false
	}
	switch refusal.Code {
	case "invalid_auth", "token_revoked", "not_authed", "missing_scope", "not_in_channel", "channel_not_found",
		"is_archived", "invalid_arguments", "invalid_arg_name", "invalid_thread_ts", "ratelimited":
		return true
	default:
		return false
	}
}

var replyEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

func plainReplyText(text string) string { return replyEscaper.Replace(text) }

func isUnavailable(err error) bool {
	var refusal *APIError
	return errors.As(err, &refusal) && unavailableCodes[refusal.Code]
}

type written struct {
	TS      string `json:"ts"`
	Message struct {
		TS string `json:"ts"`
	} `json:"message"`
}

func (c *Client) write(
	ctx context.Context, token, method string, parameters url.Values,
) (written, error) {
	var answer written
	if _, err := c.exchange(ctx, token, method, nil, parameters, &answer); err != nil {
		return written{}, err
	}
	if answer.TS == "" {
		answer.TS = answer.Message.TS
	}
	return answer, nil
}
