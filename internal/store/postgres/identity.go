package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

var (
	ErrUserDisabled      = errors.New("user disabled")
	ErrMembershipUnknown = errors.New("membership unknown")
	ErrLastAdmin         = errors.New("an organization must keep at least one admin")
)

type User struct {
	ID          uuid.UUID
	Issuer      string
	Subject     string
	Email       string
	DisplayName string
	DisabledAt  time.Time
	CreatedAt   time.Time
}

func (u User) Disabled() bool { return !u.DisabledAt.IsZero() }

type Identity struct {
	Issuer      string
	Subject     string
	Email       string
	DisplayName string
}

type Member struct {
	UserID      uuid.UUID
	Email       string
	DisplayName string
	Role        authz.Role
	Disabled    bool

	CreatedAt time.Time
}

type MemberList struct {
	Members []Member
	Next    string
}

func orEmptyText(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func (p *Database) membershipOf(ctx context.Context, user uuid.UUID) (authz.Membership, error) {
	row, err := p.queries.MembershipOf(ctx, user)
	if errors.Is(err, pgx.ErrNoRows) {
		return authz.Membership{}, ErrMembershipUnknown
	}
	if err != nil {
		return authz.Membership{}, fmt.Errorf("reading a membership: %w", err)
	}
	role, known := authz.ParseRole(row.Role)
	if !known {
		return authz.Membership{}, ErrMembershipUnknown
	}
	return authz.Membership{Organization: row.OrgID, DisplayName: row.DisplayName, Role: role}, nil
}

func userFromRow(row dbgen.AppUser) User {
	return User{
		ID: row.UserID, Issuer: row.Issuer, Subject: row.Subject, Email: row.Email,
		DisplayName: row.DisplayName, DisabledAt: row.DisabledAt.Time, CreatedAt: row.CreatedAt,
	}
}

func (p *Database) ListMembers(
	ctx context.Context, principal authz.Principal, organization uuid.UUID, page Page,
) (MemberList, error) {
	if principal.Organization() != organization {
		return MemberList{}, ErrNotAMember
	}
	if _, err := p.poolForOrganization(organization); err != nil {
		return MemberList{}, err
	}
	after, afterID, err := decodeCursor(page.After, "createdAt")
	if err != nil {
		return MemberList{}, err
	}
	limit := pageLimit(page.Limit)
	params := dbgen.ListMembersParams{OrgID: organization, PageSize: int32(limit + 1)}
	if after != nil {
		params.AfterTime = pgtype.Timestamptz{Time: *after, Valid: true}
		params.AfterID = pgtype.UUID{Bytes: *afterID, Valid: true}
	}
	rows, err := p.queries.ListMembers(ctx, params)
	if err != nil {
		return MemberList{}, fmt.Errorf("reading members: %w", err)
	}
	list := MemberList{Members: make([]Member, 0, min(len(rows), limit))}
	if len(rows) > limit {
		last := rows[limit-1]
		list.Next = encodeCursor("createdAt", last.CreatedAt, last.UserID)
		rows = rows[:limit]
	}
	for _, row := range rows {
		list.Members = append(list.Members, memberFromRow(dbgen.ReadMemberRow(row)))
	}
	return list, nil
}

func memberFromRow(row dbgen.ReadMemberRow) Member {
	return Member{
		UserID: row.UserID, Email: row.Email, DisplayName: row.DisplayName, Role: authz.Role(row.Role),
		Disabled: row.DisabledAt.Valid, CreatedAt: row.CreatedAt,
	}
}

func (p *Database) UpdateMembership(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	user uuid.UUID, wantedRole authz.Role,
) (Member, error) {
	if principal.Organization() != organization {
		return Member{}, ErrNotAMember
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return Member{}, err
	}
	var result Member
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if err := lockOrganizationForMembershipChange(ctx, queries, organization); err != nil {
			return err
		}
		currentRole, err := lockMembershipRole(ctx, queries, organization, user)
		if err != nil {
			return err
		}
		role := string(wantedRole)
		if currentRole == string(authz.Admin) && role != string(authz.Admin) {
			if err := refuseIfLastAdmin(ctx, queries, organization, user); err != nil {
				return err
			}
		}
		if err := queries.SetMembershipRole(ctx, dbgen.SetMembershipRoleParams{
			OrgID: organization, UserID: user, Role: role,
		}); err != nil {
			return fmt.Errorf("updating a membership: %w", err)
		}
		row, err := queries.ReadMember(ctx, dbgen.ReadMemberParams{UserID: user, OrgID: organization})
		if err != nil {
			return fmt.Errorf("reading updated membership: %w", err)
		}
		result = memberFromRow(row)
		return recordMutationAudit(ctx, queries, principal, audit.ActionMembershipChanged,
			audit.Target{Kind: audit.TargetUser, ID: user.String()}, audit.Detail{
				"beforeRole": currentRole, "afterRole": role,
			})
	})
	if err != nil {
		return Member{}, err
	}
	return result, nil
}

func (p *Database) RemoveMembership(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	user uuid.UUID,
) error {
	if principal.Organization() != organization {
		return ErrNotAMember
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if err := lockOrganizationForMembershipChange(ctx, queries, organization); err != nil {
			return err
		}
		role, err := lockMembershipRole(ctx, queries, organization, user)
		if err != nil {
			return err
		}
		if role == string(authz.Admin) {
			if err := refuseIfLastAdmin(ctx, queries, organization, user); err != nil {
				return err
			}
		}

		if err := queries.RemoveMembership(ctx, dbgen.RemoveMembershipParams{
			OrgID: organization, UserID: user,
		}); err != nil {
			return fmt.Errorf("removing a membership: %w", err)
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionMembershipRevoked,
			audit.Target{Kind: audit.TargetUser, ID: user.String()}, audit.Detail{"before": role})
	})
}

func lockMembershipRole(ctx context.Context, queries *dbgen.Queries, organization, user uuid.UUID) (string, error) {
	role, err := queries.LockMembershipRole(ctx, dbgen.LockMembershipRoleParams{OrgID: organization, UserID: user})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrMembershipUnknown
	}
	if err != nil {
		return "", fmt.Errorf("reading a membership: %w", err)
	}
	return role, nil
}

// Serialize membership mutations that can affect the Organization's last administrator.
func lockOrganizationForMembershipChange(ctx context.Context, queries *dbgen.Queries, organization uuid.UUID) error {
	_, err := queries.LockOrganizationForMembershipChange(ctx, organization)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrUnknownOrganization
	}
	if err != nil {
		return fmt.Errorf("locking organization membership changes: %w", err)
	}
	return nil
}

func refuseIfLastAdmin(ctx context.Context, queries *dbgen.Queries, organization, except uuid.UUID) error {
	exists, err := queries.OtherAdminExists(ctx, dbgen.OtherAdminExistsParams{
		OrgID: organization, Role: string(authz.Admin), UserID: except,
	})
	if err != nil {
		return fmt.Errorf("checking for another admin: %w", err)
	}
	if !exists {
		return ErrLastAdmin
	}
	return nil
}
