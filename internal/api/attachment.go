package api

import (
	"bytes"
	"context"
	"errors"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
)

// Bound multipart buffering and decoded image memory independently.
const maxAttachmentBytes = 8 << 20

func (h Handlers) uploadAttachment(w http.ResponseWriter, r *http.Request) {
	if h.Objects == nil {
		writeJSON(w, http.StatusServiceUnavailable, errorView{Error: "attachment storage unavailable"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAttachmentBytes+(64<<10))
	file, data, err := readAttachment(r)
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			writeJSON(w, http.StatusRequestEntityTooLarge, errorView{Error: "attachment too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, errorView{Error: "upload one UTF-8 text, PNG or JPEG file"})
		return
	}
	actor := authz.MustPrincipal(r.Context())
	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	if err := h.Database.StageAttachment(ctx, actor, actor.Organization(), file); err != nil {
		if errors.Is(err, conversation.ErrAttachment) {
			writeJSON(w, http.StatusTooManyRequests, errorView{Error: "too many staged attachments"})
			return
		}
		h.fail(w, r, err)
		return
	}
	// An interrupted upload keeps its expiring row so maintenance can retry deletion.
	if err = h.Objects.Put(ctx, actor.Organization(), file.ID, data); err == nil {
		err = h.Database.CompleteAttachment(ctx, actor, actor.Organization(), file.ID)
	}
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, errorView{Error: "attachment upload failed"})
		return
	}
	writeJSON(w, http.StatusCreated, file)
}

func readAttachment(r *http.Request) (conversation.Attachment, []byte, error) {
	var file conversation.Attachment
	reader, err := r.MultipartReader()
	if err != nil {
		return file, nil, err
	}
	part, err := reader.NextRawPart()
	if err != nil {
		return file, nil, err
	}
	name := strings.TrimSpace(part.FileName())
	if part.FormName() != "file" || name == "" || len(name) > 255 || !utf8.ValidString(name) || strings.ContainsAny(name, "/\\") || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return file, nil, conversation.ErrAttachment
	}
	data, err := io.ReadAll(io.LimitReader(part, maxAttachmentBytes+1))
	if err != nil {
		return file, nil, err
	}
	if len(data) > maxAttachmentBytes {
		return file, nil, &http.MaxBytesError{Limit: maxAttachmentBytes}
	}
	if _, err = reader.NextRawPart(); !errors.Is(err, io.EOF) || len(data) == 0 {
		return file, nil, conversation.ErrAttachment
	}
	media := http.DetectContentType(data)
	switch media {
	case "image/png", "image/jpeg":
		cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
		if err != nil || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > 16000000/cfg.Height {
			return file, nil, conversation.ErrAttachment
		}
		if _, _, err = image.Decode(bytes.NewReader(data)); err != nil {
			return file, nil, conversation.ErrAttachment
		}
	default:
		if !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
			return file, nil, conversation.ErrAttachment
		}
		media = "text/plain"
	}
	return conversation.Attachment{ID: uuid.New(), Name: name, Size: int64(len(data)), MediaType: media}, data, nil
}

func (h Handlers) removeAttachment(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("attachmentId"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorView{Error: "invalid attachment ID"})
		return
	}
	actor := authz.MustPrincipal(r.Context())
	err = h.Database.RemoveAttachment(r.Context(), actor, actor.Organization(), id)
	if errors.Is(err, conversation.ErrAttachment) {
		writeJSON(w, http.StatusNotFound, errorView{Error: "attachment not found"})
		return
	}
	if err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
