package attachment

import (
	"bytes"
	"context"
	"errors"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

// Limit buffered file data and decoded pixels independently. A message shares one upload budget.
const MaxBytes = 8 * 1024 * 1024
const maxPixels = 16_000_000

var (
	ErrUnavailable        = errors.New("attachment unavailable")
	ErrStorageUnavailable = errors.New("attachment storage unavailable")
	ErrTooLarge           = errors.New("attachment input exceeds 8 MiB")
	ErrQuota              = errors.New("too many staged attachments")
)

type File struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	MediaType string    `json:"mediaType"`
	Size      int64     `json:"size"`
}

type Store interface {
	UploadAttachment(context.Context, authz.Principal, uuid.UUID, File, []byte) error
	DownloadAttachment(context.Context, authz.Principal, uuid.UUID, uuid.UUID) (File, []byte, error)
	RemoveAttachment(context.Context, authz.Principal, uuid.UUID, uuid.UUID) error
}

func New(name string, data []byte) (File, error) {
	name = strings.TrimSpace(name)
	if len(data) > MaxBytes {
		return File{}, ErrTooLarge
	}
	if len(data) == 0 || name == "" || len(name) > 255 || !utf8.ValidString(name) ||
		strings.ContainsAny(name, "/\\") || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return File{}, ErrUnavailable
	}
	mediaType := http.DetectContentType(data)
	switch mediaType {
	case "image/png", "image/jpeg":
		cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
		if err != nil || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > maxPixels/cfg.Height {
			return File{}, ErrUnavailable
		}
		if _, _, err = image.Decode(bytes.NewReader(data)); err != nil {
			return File{}, ErrUnavailable
		}
	default:
		if !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
			return File{}, ErrUnavailable
		}
		mediaType = "text/plain"
	}
	return File{
		ID:        uuid.New(),
		Name:      name,
		MediaType: mediaType,
		Size:      int64(len(data)),
	}, nil
}
