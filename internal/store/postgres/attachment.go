package storage

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) StageAttachment(ctx context.Context, actor authz.Principal, org uuid.UUID, file conversation.Attachment) error {
	if org != actor.Organization() || org == uuid.Nil || actor.UserID() == uuid.Nil || !actor.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		q := p.queries.WithTx(tx)
		if err := lockOrganizationAdmissions(ctx, q, org); err != nil {
			return err
		}
		if err := authorizeAgentActor(ctx, q, org, authz.ConversationWrite, actor.UserID().String()); err != nil {
			return err
		}
		return attachmentResult(q.StageAttachment(ctx, dbgen.StageAttachmentParams{
			OrgID:        org,
			AttachmentID: file.ID,
			UploaderID:   actor.UserID(),
			Filename:     file.Name,
			MediaType:    file.MediaType,
			SizeBytes:    file.Size,
			MaxStaged:    32,
		}))
	})
}

func (p *Database) CompleteAttachment(ctx context.Context, actor authz.Principal, org uuid.UUID, id uuid.UUID) error {
	if org == uuid.Nil || org != actor.Organization() || !actor.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	return attachmentResult(p.queries.CompleteAttachment(ctx, dbgen.CompleteAttachmentParams{
		OrgID: org, AttachmentID: id, UploaderID: actor.UserID(),
	}))
}

func (p *Database) RemoveAttachment(ctx context.Context, actor authz.Principal, org uuid.UUID, id uuid.UUID) error {
	if org == uuid.Nil || org != actor.Organization() || !actor.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	return attachmentResult(p.queries.RemoveAttachment(ctx, dbgen.RemoveAttachmentParams{
		OrgID: org, AttachmentID: id, UploaderID: actor.UserID(),
	}))
}

func attachmentResult(rows int64, err error) error {
	if err != nil {
		return err
	}
	if rows != 1 {
		return conversation.ErrAttachment
	}
	return nil
}

func associateAttachments(ctx context.Context, q *dbgen.Queries, actor authz.Principal, chat uuid.UUID, sequence int64, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	n, err := q.AssociateAttachments(ctx, dbgen.AssociateAttachmentsParams{
		OrgID:      actor.Organization(),
		UploaderID: actor.UserID(),
		Chat:       chat,
		Seq:        sequence,
		Ids:        ids,
	})
	if err != nil {
		return err
	}
	if n != int64(len(ids)) {
		return conversation.ErrAttachment
	}
	return nil
}

// Expired uploads cannot be associated. Delete bytes before forgetting the retry key.
func (p *Database) CleanupAttachments(ctx context.Context, remove func(context.Context, uuid.UUID, uuid.UUID) error) error {
	due, err := p.queries.ExpiredAttachments(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, file := range due {
		if err := remove(ctx, file.OrgID, file.AttachmentID); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := p.queries.ForgetAttachment(ctx, dbgen.ForgetAttachmentParams(file)); err != nil {
			return err
		}
	}
	return errors.Join(failures...)
}
