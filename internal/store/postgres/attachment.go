package storage

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) UploadAttachment(
	ctx context.Context, actor authz.Principal, org uuid.UUID, file attachment.File, data []byte,
) error {
	if org != actor.Organization() || org == uuid.Nil || actor.UserID() == uuid.Nil ||
		!actor.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	// Bound outstanding uploads per uploader, including incomplete object writes.
	params := dbgen.StageAttachmentParams{
		OrgID:        org,
		AttachmentID: file.ID,
		UploaderID:   actor.UserID(),
		Filename:     file.Name,
		MediaType:    file.MediaType,
		SizeBytes:    file.Size,
		MaxStaged:    32,
	}
	attachmentStore := p.AttachmentStore
	if attachmentStore == nil {
		params.Content = data
	} else {
		params.StorageLocation = attachmentStore.Location()
	}
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		q := p.queries.WithTx(tx)
		if err := lockOrganizationAdmissions(ctx, q, org); err != nil {
			return err
		}
		if err := authorizeAgentActor(ctx, q, org, authz.ConversationWrite, actor.UserID().String()); err != nil {
			return err
		}
		n, err := q.StageAttachment(ctx, params)
		if err == nil && n == 0 {
			return attachment.ErrQuota
		}
		return err
	})
	if err != nil || attachmentStore == nil {
		return err
	}

	// Do not hold a transaction across S3. Interrupted uploads retain their expiry.
	if err := attachmentStore.Put(ctx, org, file.ID, data); err != nil {
		return attachment.ErrStorageUnavailable
	}
	n, err := p.queries.CompleteAttachment(ctx, dbgen.CompleteAttachmentParams{
		OrgID:        org,
		AttachmentID: file.ID,
		UploaderID:   actor.UserID(),
	})
	if err == nil && n == 0 {
		return attachment.ErrUnavailable
	}
	return err
}

func (p *Database) RemoveAttachment(ctx context.Context, actor authz.Principal, org, id uuid.UUID) error {
	if org == uuid.Nil || org != actor.Organization() || !actor.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	n, err := p.queries.RemoveAttachment(ctx, dbgen.RemoveAttachmentParams{
		OrgID:        org,
		AttachmentID: id,
		UploaderID:   actor.UserID(),
	})
	if err == nil && n == 0 {
		return attachment.ErrUnavailable
	}
	return err
}

func (p *Database) DownloadAttachment(
	ctx context.Context, actor authz.Principal, org, id uuid.UUID,
) (attachment.File, []byte, error) {
	if org == uuid.Nil || org != actor.Organization() || !actor.HavePermission(authz.ConversationRead) {
		return attachment.File{}, nil, authz.ErrNotAMember
	}
	row, err := p.queries.DownloadAttachment(ctx, dbgen.DownloadAttachmentParams{
		OrgID:        org,
		AttachmentID: id,
		UploaderID:   actor.UserID(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return attachment.File{}, nil, attachment.ErrUnavailable
	}
	if err != nil {
		return attachment.File{}, nil, attachment.ErrStorageUnavailable
	}
	data, err := p.attachmentContent(ctx, org, id, row.StorageLocation, row.SizeBytes, row.Content, false)
	if err != nil {
		return attachment.File{}, nil, attachment.ErrStorageUnavailable
	}
	return attachment.File{ID: id, Name: row.Filename, MediaType: row.MediaType, Size: row.SizeBytes}, data, err
}

func (p *Database) attachmentContent(
	ctx context.Context, org, id uuid.UUID, location string, size int64, content []byte, executionRead bool,
) ([]byte, error) {
	if location == "" {
		return content, nil
	}
	if p.AttachmentStore == nil || p.AttachmentStore.Location() != location {
		return nil, attachment.ErrUnavailable
	}
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	data, err := p.AttachmentStore.Get(readCtx, org, id, size, executionRead)
	if errors.Is(err, attachment.ErrUnavailable) {
		return nil, err
	}
	if err != nil {
		return nil, attachment.ErrStorageUnavailable
	}
	return data, nil
}

func associateAttachments(
	ctx context.Context, q *dbgen.Queries, actor authz.Principal, chat uuid.UUID, sequence int64, ids []uuid.UUID,
) ([]attachment.File, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := q.AssociateAttachments(ctx, dbgen.AssociateAttachmentsParams{
		OrgID:      actor.Organization(),
		UploaderID: actor.UserID(),
		Chat:       chat,
		Seq:        sequence,
		Ids:        ids,
	})
	if err != nil {
		return nil, err
	}
	if len(rows) != len(ids) {
		return nil, attachment.ErrUnavailable
	}
	var total int64
	files := make([]attachment.File, len(rows))
	for _, row := range rows {
		total += row.SizeBytes
		if total > attachment.MaxBytes {
			return nil, attachment.ErrTooLarge
		}
		files[row.Ordinal-1] = attachment.File{
			ID:        row.AttachmentID,
			Name:      row.Filename,
			MediaType: row.MediaType,
			Size:      row.SizeBytes,
		}
	}
	return files, nil
}

func messageAttachments(
	ctx context.Context, q *dbgen.Queries, org, chat uuid.UUID, sequence int64,
) ([]attachment.File, error) {
	rows, err := q.MessageAttachments(ctx, dbgen.MessageAttachmentsParams{OrgID: org, Chat: chat, Seq: sequence})
	if err != nil {
		return nil, err
	}
	files := make([]attachment.File, len(rows))
	for i, row := range rows {
		files[i] = attachment.File{
			ID:        row.AttachmentID,
			Name:      row.Filename,
			MediaType: row.MediaType,
			Size:      row.SizeBytes,
		}
	}
	return files, nil
}

// A fixed cutoff and keyset cursor let later batches progress past failed deletes.
func (p *Database) CleanupAttachments(ctx context.Context) error {
	page := dbgen.ExpiredAttachmentsParams{
		Cutoff:      pgtype.Timestamptz{Time: time.Now(), Valid: true},
		AfterExpiry: pgtype.Timestamptz{InfinityModifier: pgtype.NegativeInfinity, Valid: true},
	}
	var failure error
	for {
		rows, err := p.queries.ExpiredAttachments(ctx, page)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return failure
		}
		removed := make(map[uuid.UUID][]uuid.UUID)
		for _, row := range rows {
			page.AfterExpiry, page.AfterOrg, page.AfterID = row.Expiry, row.OrgID, row.AttachmentID
			if row.StorageLocation != "" {
				if p.AttachmentStore == nil || p.AttachmentStore.Location() != row.StorageLocation ||
					p.AttachmentStore.Delete(ctx, row.OrgID, row.AttachmentID) != nil {
					failure = errors.New("attachment object deletion failed")
					continue
				}
			}
			removed[row.OrgID] = append(removed[row.OrgID], row.AttachmentID)
		}
		for org, ids := range removed {
			err := p.queries.ForgetAttachments(ctx, dbgen.ForgetAttachmentsParams{
				OrgID:  org,
				Ids:    ids,
				Cutoff: page.Cutoff,
			})
			if err != nil {
				return err
			}
		}
	}
}
