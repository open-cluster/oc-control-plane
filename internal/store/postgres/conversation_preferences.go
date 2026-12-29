package storage

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func optionalBool(value *bool) pgtype.Bool {
	if value == nil {
		return pgtype.Bool{}
	}
	return pgtype.Bool{Bool: *value, Valid: true}
}

func (p *Database) SetConversationPreferences(ctx context.Context, who authz.Principal, org, id uuid.UUID, changes conversation.Preferences) error {
	if who.Organization() != org || !who.HavePermission(authz.ConversationRead) {
		return ErrNotAMember
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		_, err := queries.LockWebConversation(ctx, dbgen.LockWebConversationParams{OrgID: org, ConversationID: id})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		if err := queries.SetConversationPreferences(ctx, dbgen.SetConversationPreferencesParams{
			OrgID:          org,
			UserID:         who.UserID(),
			ConversationID: id,
			Pinned:         optionalBool(changes.Pinned),
			Archived:       optionalBool(changes.Archived),
		}); err != nil {
			return err
		}
		return queries.ClearEmptyConversationPreferences(ctx, dbgen.ClearEmptyConversationPreferencesParams{
			OrgID:          org,
			UserID:         who.UserID(),
			ConversationID: id,
		})
	})
}
