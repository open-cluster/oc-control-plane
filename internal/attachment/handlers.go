package attachment

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

type Handlers struct{ Store Store }

func (h Handlers) Routes() []authz.Route {
	const base = "/api/v1/attachments"
	const path = base + "/{attachmentId}"
	return []authz.Route{
		{Method: http.MethodPost, Pattern: base, Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.upload)},
		{Method: http.MethodGet, Pattern: path, Permission: authz.ConversationRead, Handler: http.HandlerFunc(h.download)},
		{Method: http.MethodDelete, Pattern: path, Permission: authz.ConversationWrite, Handler: http.HandlerFunc(h.remove)},
	}
}

func (h Handlers) upload(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, MaxBytes+64*1024)
	file, data, err := readAttachment(r)
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) || errors.Is(err, ErrTooLarge) {
			fail(w, http.StatusRequestEntityTooLarge, ErrTooLarge.Error())
		} else {
			fail(w, http.StatusBadRequest, "upload one UTF-8 text, PNG or JPEG file")
		}
		return
	}
	actor := authz.MustPrincipal(r.Context())
	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	if err = h.Store.UploadAttachment(ctx, actor, actor.Organization(), file, data); err != nil {
		if errors.Is(err, ErrQuota) {
			fail(w, http.StatusTooManyRequests, ErrQuota.Error())
			return
		}
		fail(w, http.StatusServiceUnavailable, "attachment upload failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(file)
}

func readAttachment(r *http.Request) (File, []byte, error) {
	reader, err := r.MultipartReader()
	if err != nil {
		return File{}, nil, err
	}
	part, err := reader.NextRawPart()
	if err != nil || part.FormName() != "file" {
		return File{}, nil, ErrUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(part, MaxBytes+1))
	if err != nil {
		return File{}, nil, err
	}
	if len(data) > MaxBytes {
		return File{}, nil, ErrTooLarge
	}
	if _, err = reader.NextRawPart(); !errors.Is(err, io.EOF) {
		return File{}, nil, ErrUnavailable
	}
	file, err := New(part.FileName(), data)
	return file, data, err
}

func (h Handlers) download(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("attachmentId"))
	if err != nil {
		fail(w, http.StatusBadRequest, "invalid attachment ID")
		return
	}
	actor := authz.MustPrincipal(r.Context())
	file, data, err := h.Store.DownloadAttachment(r.Context(), actor, actor.Organization(), id)
	if errors.Is(err, ErrUnavailable) || errors.Is(err, authz.ErrNotAMember) {
		fail(w, http.StatusNotFound, "attachment unavailable")
		return
	}
	if err != nil {
		fail(w, http.StatusServiceUnavailable, ErrStorageUnavailable.Error())
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": file.Name}))
	w.Header().Set("Content-Type", file.MediaType)
	_, _ = w.Write(data)
}

func (h Handlers) remove(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("attachmentId"))
	if err != nil {
		fail(w, http.StatusBadRequest, "invalid attachment ID")
		return
	}
	actor := authz.MustPrincipal(r.Context())
	err = h.Store.RemoveAttachment(r.Context(), actor, actor.Organization(), id)
	if errors.Is(err, ErrUnavailable) {
		fail(w, http.StatusNotFound, "attachment not found")
		return
	}
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "attachment removal failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func fail(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}
