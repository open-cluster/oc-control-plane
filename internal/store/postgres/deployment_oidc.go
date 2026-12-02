package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

type DeploymentSignInFlow struct {
	CodeVerifier string
	Nonce        string
	ReturnTo     string
	ExpiresAt    time.Time
}

var ErrFlowUnknown = errors.New("sign-in flow unknown")

func (p *Database) StartDeploymentSignIn(ctx context.Context, flow DeploymentSignInFlow, state string) error {
	digest := sha256.Sum256([]byte(state))
	if err := p.queries.ExpireDeploymentSignIns(ctx); err != nil {
		return fmt.Errorf("expiring deployment sign-ins: %w", err)
	}
	if err := p.queries.CreateDeploymentSignIn(ctx, dbgen.CreateDeploymentSignInParams{
		StateDigest:  digest[:],
		CodeVerifier: pgtype.Text{String: flow.CodeVerifier, Valid: flow.CodeVerifier != ""},
		Nonce:        pgtype.Text{String: flow.Nonce, Valid: flow.Nonce != ""},
		ReturnTo:     flow.ReturnTo, ExpiresAt: flow.ExpiresAt,
	}); err != nil {
		return fmt.Errorf("starting deployment sign-in: %w", err)
	}
	return nil
}

func (p *Database) RedeemDeploymentSignIn(ctx context.Context, state string) (DeploymentSignInFlow, error) {
	digest := sha256.Sum256([]byte(state))
	row, err := p.queries.RedeemDeploymentSignIn(ctx, digest[:])
	if errors.Is(err, pgx.ErrNoRows) {
		return DeploymentSignInFlow{}, ErrFlowUnknown
	}
	if err != nil {
		return DeploymentSignInFlow{}, fmt.Errorf("redeeming deployment sign-in: %w", err)
	}
	return DeploymentSignInFlow{
		CodeVerifier: row.CodeVerifier.String, Nonce: row.Nonce.String,
		ReturnTo: row.ReturnTo, ExpiresAt: row.ExpiresAt,
	}, nil
}

func (p *Database) OIDCIdentity(ctx context.Context, identity Identity) (User, authz.Membership, error) {
	row, err := p.queries.UpdateOIDCIdentity(ctx, dbgen.UpdateOIDCIdentityParams{
		Email: identity.Email, DisplayName: identity.DisplayName, Issuer: identity.Issuer, Subject: identity.Subject,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return User{}, authz.Membership{}, ErrLocalCredentialUnknown
	}
	if err != nil {
		return User{}, authz.Membership{}, fmt.Errorf("resolving a deployment OIDC identity: %w", err)
	}
	if row.DisabledAt.Valid {
		return User{}, authz.Membership{}, ErrUserDisabled
	}
	membership, err := p.membershipOf(ctx, row.UserID)
	if errors.Is(err, ErrMembershipUnknown) {
		return User{}, authz.Membership{}, ErrLocalCredentialUnknown
	}
	return userFromRow(row), membership, err
}
