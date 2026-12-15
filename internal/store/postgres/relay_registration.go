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
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

var ErrEnrolmentRefused = errors.New("relay enrolment refused")

type EnrolmentRefusal int

const (
	RefusalNone EnrolmentRefusal = iota
	RefusalTokenUnknown
	RefusalTokenExpired
	RefusalTokenAlreadyConsumed
	RefusalTokenRevoked
	RefusalOrganizationMismatch
)

func (r EnrolmentRefusal) String() string {
	switch r {
	case RefusalNone:
		return "none"
	case RefusalTokenUnknown:
		return "token unknown"
	case RefusalTokenExpired:
		return "token expired"
	case RefusalTokenAlreadyConsumed:
		return "token already consumed"
	case RefusalTokenRevoked:
		return "token revoked"
	case RefusalOrganizationMismatch:
		return "token issued for another organization"
	default:
		return "unrecognised"
	}
}

type RelayEnrolment struct {
	TokenDigest        []byte
	CredentialDigest   []byte
	ClusterFingerprint string
	RelayVersion       string
	ProtocolVersion    uint32
	Capabilities       []byte
}

func (p *Database) EnrolRelay(
	ctx context.Context,
	organization uuid.UUID,
	enrolment RelayEnrolment,
) (uuid.UUID, EnrolmentRefusal, error) {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return uuid.Nil, RefusalNone, err
	}

	transaction, err := pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, RefusalNone, fmt.Errorf("beginning enrolment: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()

	queries := p.queries.WithTx(transaction)
	spent, err := spendBootstrapToken(ctx, queries, organization, enrolment.TokenDigest)
	if err != nil {
		return uuid.Nil, RefusalNone, err
	}
	if !spent {
		refusal, reasonErr := explainUnspendableToken(ctx, queries, organization, enrolment.TokenDigest)
		if reasonErr != nil {
			return uuid.Nil, RefusalNone, reasonErr
		}
		return uuid.Nil, refusal, ErrEnrolmentRefused
	}

	registration := relayRegistration{
		id:           uuid.New(),
		organization: organization,
		enrolment:    enrolment,
	}
	if err = insertRegistration(ctx, queries, registration); err != nil {
		return uuid.Nil, RefusalNone, err
	}
	registrationID := registration.id
	if err = transaction.Commit(ctx); err != nil {
		return uuid.Nil, RefusalNone, fmt.Errorf("committing enrolment: %w", err)
	}
	return registrationID, RefusalNone, nil
}

func spendBootstrapToken(ctx context.Context, queries *dbgen.Queries, organization uuid.UUID, tokenDigest []byte) (bool, error) {
	count, err := queries.ConsumeRelayBootstrapToken(ctx, dbgen.ConsumeRelayBootstrapTokenParams{
		OrgID: organization, TokenDigest: tokenDigest,
	})
	if err != nil {
		return false, fmt.Errorf("consuming bootstrap token: %w", err)
	}
	return count == 1, nil
}

func explainUnspendableToken(ctx context.Context, queries *dbgen.Queries, organization uuid.UUID, tokenDigest []byte) (EnrolmentRefusal, error) {
	token, err := queries.GetRelayBootstrapRefusal(ctx, tokenDigest)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return RefusalTokenUnknown, nil
	case err != nil:
		return RefusalNone, fmt.Errorf("auditing refused enrolment: %w", err)
	case token.OrgID != organization:
		return RefusalOrganizationMismatch, nil
	case token.Revoked:
		return RefusalTokenRevoked, nil
	case token.Consumed:
		return RefusalTokenAlreadyConsumed, nil
	case token.Expired:
		return RefusalTokenExpired, nil
	default:
		return RefusalTokenAlreadyConsumed, nil
	}
}

type relayRegistration struct {
	id           uuid.UUID
	organization uuid.UUID
	enrolment    RelayEnrolment
}

func insertRegistration(ctx context.Context, queries *dbgen.Queries, registration relayRegistration) error {
	enrolment := registration.enrolment
	err := queries.InsertRelayRegistration(ctx, dbgen.InsertRelayRegistrationParams{
		RegistrationID:     registration.id,
		OrgID:              registration.organization,
		CredentialDigest:   enrolment.CredentialDigest,
		ClusterFingerprint: enrolment.ClusterFingerprint,
		RelayVersion:       enrolment.RelayVersion,
		ProtocolVersion:    pgtype.Int8{Int64: int64(enrolment.ProtocolVersion), Valid: enrolment.ProtocolVersion != 0},
		Capabilities:       enrolment.Capabilities,
	})
	if err != nil {
		return fmt.Errorf("recording relay registration: %w", err)
	}
	return nil
}

func (p *Database) VerifyRelayCredential(
	ctx context.Context,
	organization uuid.UUID,
	registrationID uuid.UUID,
	credentialDigest []byte,
) (bool, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return false, err
	}
	matches, err := p.queries.VerifyRelayRegistrationCredential(ctx, dbgen.VerifyRelayRegistrationCredentialParams{
		OrgID:            organization,
		RegistrationID:   registrationID,
		CredentialDigest: credentialDigest,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("verifying relay credential: %w", err)
	}
	return matches, nil
}

func (p *Database) IssueOperatorBootstrapToken(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	tokenDigest []byte, expiresAt time.Time,
) error {
	if principal.Organization() != organization {
		return ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		queries := p.queries.WithTx(transaction)
		if err := queries.IssueRelayBootstrapToken(ctx, dbgen.IssueRelayBootstrapTokenParams{
			OrgID: organization, TokenDigest: tokenDigest, ExpiresAt: expiresAt,
		}); err != nil {
			return fmt.Errorf("issuing a bootstrap token: %w", err)
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionRelayBootstrapIssued,
			audit.Target{Kind: audit.TargetRelay, ID: "bootstrap-token"}, audit.Detail{
				"expiresAt": expiresAt.UTC().Format(time.RFC3339),
				"effect": "a single-use relay enrolment token was issued and shown once; " +
					"it cannot be read back",
			})
	})
}
