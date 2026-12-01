package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

var (
	ErrLocalBootstrapComplete = errors.New("a local administrator already exists")
	ErrLocalCredentialUnknown = errors.New("local credential unknown")
	ErrLocalAccountExists     = errors.New("local account already exists")
)

const LocalIssuer = "opencluster:local"

type LocalIdentity struct {
	User         User
	Membership   authz.Membership
	PasswordHash string
}

func (p *Database) BootstrapLocalUser(
	ctx context.Context, organizationName, email, displayName, passwordHash string,
	digest []byte, sourceAddress string,
) (User, session.Session, error) {
	var user User
	var issued session.Session
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if err := queries.LockLocalBootstrap(ctx); err != nil {
			return fmt.Errorf("locking local bootstrap: %w", err)
		}
		// Organizations survive account removal, so deleting a User cannot reopen signup.
		initialized, err := queries.LocalBootstrapInitialized(ctx)
		if err != nil {
			return fmt.Errorf("checking local bootstrap: %w", err)
		}
		if initialized.Bool {
			return ErrLocalBootstrapComplete
		}
		normalized := strings.ToLower(strings.TrimSpace(email))
		row, err := queries.CreateLocalUser(ctx, dbgen.CreateLocalUserParams{
			Issuer: LocalIssuer, Email: normalized, DisplayName: displayName,
		})
		if err != nil {
			return fmt.Errorf("creating the first local user: %w", err)
		}
		user = userFromRow(row)
		organization, err := queries.CreateInitialOrganization(ctx, organizationName)
		if err != nil {
			return fmt.Errorf("creating the first organization: %w", err)
		}
		if _, err := queries.CreateOrganizationMembership(ctx, dbgen.CreateOrganizationMembershipParams{
			OrgID: organization, UserID: user.ID, Role: string(authz.Admin),
		}); err != nil {
			return fmt.Errorf("granting the first membership: %w", err)
		}
		if err := queries.StoreLocalPassword(ctx, dbgen.StoreLocalPasswordParams{
			UserID: user.ID, PasswordHash: passwordHash,
		}); err != nil {
			return fmt.Errorf("storing the first local password: %w", err)
		}
		issued, err = insertSession(ctx, queries, user.ID, digest)
		if err != nil {
			return err
		}
		return writeEvent(ctx, queries, audit.Event{
			Actor: audit.System("deployment bootstrap"), Action: audit.ActionLocalBootstrapCompleted,
			Target: audit.Target{Kind: audit.TargetUser, ID: user.ID.String()}, Outcome: audit.OutcomeAllowed,
			SourceAddress: sourceAddress,
		})
	})
	if err != nil {
		return User{}, session.Session{}, err
	}
	return user, issued, nil
}

func (p *Database) LocalIdentityByEmail(ctx context.Context, email string) (LocalIdentity, error) {
	row, err := p.queries.LocalIdentityByEmail(ctx, dbgen.LocalIdentityByEmailParams{
		Issuer: LocalIssuer, Email: strings.TrimSpace(email),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return LocalIdentity{}, ErrLocalCredentialUnknown
	}
	if err != nil {
		return LocalIdentity{}, fmt.Errorf("reading a local identity: %w", err)
	}
	if row.AppUser.DisabledAt.Valid {
		return LocalIdentity{}, ErrUserDisabled
	}
	membership, err := p.membershipOf(ctx, row.AppUser.UserID)
	if errors.Is(err, ErrMembershipUnknown) {
		return LocalIdentity{}, ErrLocalCredentialUnknown
	}
	if err != nil {
		return LocalIdentity{}, err
	}
	return LocalIdentity{User: userFromRow(row.AppUser), Membership: membership, PasswordHash: row.PasswordHash}, nil
}

func (p *Database) RehashLocalPassword(ctx context.Context, user uuid.UUID, previous, replacement string) error {
	if err := p.queries.RehashLocalPassword(ctx, dbgen.RehashLocalPasswordParams{
		UserID: user, Previous: previous, Replacement: replacement,
	}); err != nil {
		return fmt.Errorf("rehashing a local password: %w", err)
	}
	return nil
}

func (p *Database) CreateLocalMember(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	email, displayName, passwordHash string, role authz.Role,
) (Member, error) {
	if principal.Organization() != organization {
		return Member{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return Member{}, err
	}
	var result Member
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		normalized := strings.ToLower(strings.TrimSpace(email))
		user, err := queries.CreateLocalUser(ctx, dbgen.CreateLocalUserParams{
			Issuer: LocalIssuer, Email: normalized, DisplayName: displayName,
		})
		if isUniqueViolation(err, "app_user_identity_is_the_issuer_and_subject") {
			return ErrLocalAccountExists
		}
		if err != nil {
			return fmt.Errorf("creating a local member: %w", err)
		}
		if err := queries.StoreLocalPassword(ctx, dbgen.StoreLocalPasswordParams{
			UserID: user.UserID, PasswordHash: passwordHash,
		}); err != nil {
			return fmt.Errorf("storing a local password: %w", err)
		}
		member, err := queries.CreateOrganizationMembership(ctx, dbgen.CreateOrganizationMembershipParams{
			OrgID: organization, UserID: user.UserID, Role: string(role),
		})
		if err != nil {
			return fmt.Errorf("granting a local membership: %w", err)
		}
		result = Member{
			UserID: member.UserID, Role: authz.Role(member.Role), CreatedAt: member.CreatedAt,
			Email: normalized, DisplayName: displayName,
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionUserProvisioned,
			audit.Target{Kind: audit.TargetUser, ID: user.UserID.String()}, audit.Detail{"email": normalized, "role": string(role)})
	})
	if err != nil {
		return Member{}, err
	}
	return result, nil
}

func (p *Database) LocalPasswordHash(ctx context.Context, principal authz.Principal) (string, error) {
	user := principal.UserID()
	if user == uuid.Nil {
		return "", ErrLocalCredentialUnknown
	}
	encoded, err := p.queries.LocalPasswordHash(ctx, dbgen.LocalPasswordHashParams{UserID: user, Issuer: LocalIssuer})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLocalCredentialUnknown
	}
	if err != nil {
		return "", fmt.Errorf("reading local verifier: %w", err)
	}
	return encoded, nil
}

func (p *Database) ChangeLocalPassword(ctx context.Context, principal authz.Principal, previous, replacement string) error {
	user := principal.UserID()
	if user == uuid.Nil {
		return ErrLocalCredentialUnknown
	}
	return p.replaceLocalPassword(ctx, user, &previous, replacement, audit.Event{
		Actor: principal.Actor(), Action: audit.ActionLocalPasswordChanged,
		SourceAddress: principal.SourceAddress(), RequestID: principal.RequestID(),
	})
}

func (p *Database) RecoverLocalPassword(ctx context.Context, user uuid.UUID, replacement string) error {
	if user == uuid.Nil {
		return ErrLocalCredentialUnknown
	}
	return p.replaceLocalPassword(ctx, user, nil, replacement, audit.Event{
		Actor: audit.System("deployment operator"), Action: audit.ActionLocalPasswordRecovered,
	})
}

func (p *Database) replaceLocalPassword(ctx context.Context, user uuid.UUID, previous *string, replacement string, event audit.Event) error {
	var expected pgtype.Text
	if previous != nil {
		expected = pgtype.Text{String: *previous, Valid: true}
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		changed, err := queries.ReplaceLocalPassword(ctx, dbgen.ReplaceLocalPasswordParams{
			UserID: user, Previous: expected, Replacement: replacement, Issuer: LocalIssuer,
		})
		if err != nil {
			return fmt.Errorf("changing local password: %w", err)
		}
		if changed != 1 {
			return ErrLocalCredentialUnknown
		}
		if err := queries.DeleteUserSessions(ctx, user); err != nil {
			return fmt.Errorf("deleting User sessions: %w", err)
		}
		event.Target = audit.Target{Kind: audit.TargetUser, ID: user.String()}
		event.Outcome = audit.OutcomeAllowed
		return writeEvent(ctx, queries, event)
	})
}
