package slack

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"unicode/utf8"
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

func (c *Client) PostReply(ctx context.Context, token string, reply Stream, text, action string) (string, error) {
	form, err := replyForm(text, action)
	if err != nil {
		return "", errors.Join(errRequestNotSent, err)
	}
	form.Set("channel", reply.Channel)
	form.Set("thread_ts", reply.Thread)
	form.Set("mrkdwn", "false")
	form.Set("unfurl_links", "false")
	form.Set("unfurl_media", "false")
	posted, err := c.write(ctx, token, methodPostMessage, form)
	if err != nil {
		return "", err
	}
	if posted.TS == "" {
		return "", errors.New("slack did not provide a reply timestamp")
	}
	return posted.TS, nil
}

func (c *Client) UpdateReply(
	ctx context.Context, token string, stream Stream, text, action string,
) error {
	form, err := replyForm(text, action)
	if err != nil {
		return err
	}
	form.Set("channel", stream.Channel)
	form.Set("ts", stream.TS)
	form.Set("parse", "full")
	_, err = c.write(ctx, token, methodUpdate, form)
	return err
}

type textObject struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type block struct {
	Type     string         `json:"type"`
	ID       string         `json:"block_id,omitempty"`
	Text     *textObject    `json:"text,omitempty"`
	Label    *textObject    `json:"label,omitempty"`
	Optional bool           `json:"optional,omitempty"`
	Element  *blockElement  `json:"element,omitempty"`
	Elements []blockElement `json:"elements,omitempty"`
}

type blockElement struct {
	Type      string        `json:"type"`
	Action    string        `json:"action_id"`
	Text      *textObject   `json:"text,omitempty"`
	Value     string        `json:"value,omitempty"`
	Options   []blockOption `json:"options,omitempty"`
	MaxLength int           `json:"max_length,omitempty"`
}

type blockOption struct {
	Text  *textObject `json:"text"`
	Value string      `json:"value"`
}

func replyForm(text, action string) (url.Values, error) {
	fallback := plainReplyText(text)
	form := url.Values{"text": {fallback}, "blocks": {"[]"}}
	long := utf8.RuneCountInString(fallback) > 4000
	if !long && action == "" {
		return form, nil
	}
	blocks := appendTextBlocks(nil, text)
	if action != "" {
		blocks = append(blocks, block{Type: "actions", Elements: []blockElement{
			{Type: "button", Action: askUserAction, Text: plainText("Answer question"), Value: action},
			{Type: "button", Action: cancelReplyAction, Text: plainText("Cancel reply"), Value: action},
		}})
	}
	encoded, err := json.Marshal(blocks)
	if err != nil {
		return nil, err
	}
	if long {
		// Slack builds accessible text from supported blocks when no fallback is supplied.
		form.Del("text")
	}
	form.Set("blocks", string(encoded))
	return form, nil
}

func appendTextBlocks(blocks []block, text string) []block {
	runes := []rune(text)
	for len(runes) > 0 {
		length := min(3000, len(runes))
		blocks = append(blocks, block{Type: "section", Text: plainText(string(runes[:length]))})
		runes = runes[length:]
	}
	return blocks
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
		"is_archived", "invalid_arguments", "invalid_arg_name", "invalid_thread_ts", "ratelimited",
		"invalid_blocks", "invalid_blocks_format", "msg_too_long", "no_text":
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
