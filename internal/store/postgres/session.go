package storage

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	dbgen2 "github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
)

type SignedIn struct {
	Session    session.Session
	User       User
	Membership authz.Membership
}

func (p *Database) IssueSession(
	ctx context.Context, organization uuid.UUID,
	userID uuid.UUID, digest []byte, actor audit.Actor, sourceAddress string, detail audit.Detail,
) (session.Session, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return session.Session{}, err
	}
	var issued session.Session
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		issued, err = issueSessionIn(ctx, p.queries.WithTx(tx), organization, userID, digest, actor, sourceAddress, detail)
		return err
	})
	if err != nil {
		return session.Session{}, err
	}
	return issued, nil
}

func (p *Database) IssueLocalSession(
	ctx context.Context,
	organization uuid.UUID,
	userID uuid.UUID,
	digest []byte,
	actor audit.Actor,
	sourceAddress string,
	detail audit.Detail,
	previous string,
) (session.Session, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return session.Session{}, err
	}
	var issued session.Session
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		current, err := queries.LockLocalPasswordForSignIn(ctx, dbgen2.LockLocalPasswordForSignInParams{
			UserID: userID, Issuer: LocalIssuer,
		})
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != previous) {
			return ErrLocalCredentialUnknown
		}
		if err != nil {
			return fmt.Errorf("checking local sign-in: %w", err)
		}
		issued, err = issueSessionIn(ctx, queries, organization, userID, digest, actor, sourceAddress, detail)
		return err
	})
	if err != nil {
		return session.Session{}, err
	}
	return issued, nil
}

func issueSessionIn(
	ctx context.Context, queries *dbgen2.Queries, organization uuid.UUID,
	userID uuid.UUID, digest []byte, actor audit.Actor, sourceAddress string, detail audit.Detail,
) (session.Session, error) {
	issued, err := insertSession(ctx, queries, userID, digest)
	if err != nil {
		return session.Session{}, err
	}
	detail = maps.Clone(detail)
	if detail == nil {
		detail = audit.Detail{}
	}
	detail["expiresAt"] = issued.ExpiresAt.UTC().Format(time.RFC3339)
	if err := writeEvent(ctx, queries, audit.Event{
		Organization:  organization.String(),
		Actor:         actor,
		Action:        audit.ActionSignInCompleted,
		Target:        audit.Target{Kind: audit.TargetSession, ID: issued.ID.String()},
		Outcome:       audit.OutcomeAllowed,
		SourceAddress: sourceAddress,
		Detail:        detail,
	}); err != nil {
		return session.Session{}, err
	}
	return issued, nil
}

func insertSession(ctx context.Context, queries *dbgen2.Queries, userID uuid.UUID, digest []byte) (session.Session, error) {
	idle, _ := session.Lifetimes()
	row, err := queries.IssueSession(ctx, dbgen2.IssueSessionParams{
		CredentialDigest: digest, UserID: userID, IdleLifetime: sessionInterval(idle),
	})
	if err != nil {
		return session.Session{}, fmt.Errorf("issuing a session: %w", err)
	}
	return session.Session{ID: row.SessionID, ExpiresAt: row.ExpiresAt}, nil
}

func (p *Database) SessionByToken(ctx context.Context, digest []byte) (SignedIn, error) {
	_, maximum := session.Lifetimes()
	row, err := p.queries.SessionByToken(ctx, dbgen2.SessionByTokenParams{
		CredentialDigest: digest, MaximumLifetime: sessionInterval(maximum),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return SignedIn{}, session.ErrUnknown
	}
	if err != nil {
		return SignedIn{}, fmt.Errorf("reading a session: %w", err)
	}
	found := SignedIn{
		Session: session.Session{ID: row.SessionID, ExpiresAt: row.ExpiresAt},
		User:    User{ID: row.UserID, Email: row.Email, DisplayName: row.DisplayName, DisabledAt: row.DisabledAt.Time},
	}
	if row.Expired {
		return found, session.ErrExpired
	}
	if row.DisabledAt.Valid {
		return found, session.ErrUnknown
	}

	membership, err := p.membershipOf(ctx, found.User.ID)
	if errors.Is(err, ErrMembershipUnknown) {
		return SignedIn{}, session.ErrUnknown
	}
	if err != nil {
		return SignedIn{}, err
	}
	found.Membership = membership
	return found, nil
}

func (p *Database) RefreshSession(ctx context.Context, principal authz.Principal, organization uuid.UUID, digest []byte) (time.Time, bool, error) {
	if principal.Organization() != organization || organization == uuid.Nil {
		return time.Time{}, false, session.ErrUnknown
	}
	const renewalThreshold = 30 * time.Minute
	idle, maximum := session.Lifetimes()
	expires, err := p.queries.RefreshSession(ctx, dbgen2.RefreshSessionParams{
		SessionID: principal.SessionID(), UserID: principal.UserID(), CredentialDigest: digest,
		OrgID: organization, IdleLifetime: sessionInterval(idle),
		MaximumLifetime: sessionInterval(maximum), RenewalWindow: sessionInterval(idle - renewalThreshold),
	})
	if err == nil {
		return expires, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, fmt.Errorf("refreshing a session: %w", err)
	}
	// A concurrent renewal or revocation may have committed since the update
	// started. Resolve against a new snapshot.
	current, err := p.SessionByToken(ctx, digest)
	if err != nil {
		return time.Time{}, false, err
	}
	if current.Session.ID != principal.SessionID() || current.User.ID != principal.UserID() ||
		current.Membership.Organization != organization {
		return time.Time{}, false, session.ErrUnknown
	}
	return current.Session.ExpiresAt, false, nil
}

func sessionInterval(lifetime time.Duration) pgtype.Interval {
	return pgtype.Interval{Microseconds: lifetime.Microseconds(), Valid: true}
}

func (p *Database) DeleteCurrentSession(ctx context.Context, principal authz.Principal) error {
	userID := principal.UserID()
	id := principal.SessionID()
	if userID == uuid.Nil || id == uuid.Nil {
		return session.ErrUnknown
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		deleted, err := queries.DeleteCurrentSession(ctx, dbgen2.DeleteCurrentSessionParams{
			SessionID: id, UserID: userID,
		})
		if err != nil {
			return fmt.Errorf("deleting session: %w", err)
		}
		if deleted != 1 {
			return session.ErrUnknown
		}
		return writeEvent(ctx, queries, audit.Event{
			Actor: principal.Actor(), Action: audit.ActionSignedOut,
			Target:  audit.Target{Kind: audit.TargetSession, ID: id.String()},
			Outcome: audit.OutcomeAllowed, SourceAddress: principal.SourceAddress(), RequestID: principal.RequestID(),
		})
	})
}

func (p *Database) PruneSessions(ctx context.Context) (int64, error) {
	deleted, err := p.queries.PruneSessions(ctx)
	if err != nil {
		return 0, fmt.Errorf("sweeping sessions: %w", err)
	}
	return deleted, nil
}
