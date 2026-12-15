package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

var _ integrations.Store = (*Database)(nil)

const integrationColumns = `integration_id, provider, name, configuration,
	       webhook_secret_digest, credential_sealed, relay_id, verification_status,
	       verified_at, verification_grants, disconnected, created_at,
	       (SELECT jsonb_build_object(
	           'key', installed.installation_key,
	           'providerActorId', installed.provider_actor_id)
	          FROM integration_installation installed
	         WHERE installed.integration_id = integration.integration_id
	           AND installed.org_id = integration.org_id)`

// CheckIntegrationCredentialKey authenticates stored credentials at startup without returning them.
func (p *Database) CheckIntegrationCredentialKey(ctx context.Context, sealer seal.Sealer) error {
	const pageSize = 128
	return pgx.BeginTxFunc(ctx, p.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		var after pgtype.UUID
		for {
			rows, err := queries.ListIntegrationCredentialChecks(ctx, dbgen.ListIntegrationCredentialChecksParams{
				AfterID: after, PageSize: pageSize,
			})
			if err != nil {
				return err
			}
			for _, row := range rows {
				if err := sealer.Check(row.CredentialSealed, integrations.CredentialBinding(row.IntegrationID)); err != nil {
					return errors.New("the configured key cannot decrypt stored credentials; restore the original deployment key")
				}
			}
			if len(rows) < pageSize {
				return nil
			}
			after = pgtype.UUID{Bytes: rows[len(rows)-1].IntegrationID, Valid: true}
		}
	})
}

func (p *Database) CreateIntegration(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	request integrations.NewIntegration,
) (integrations.Integration, error) {
	if principal.Organization() != organization {
		return integrations.Integration{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return integrations.Integration{}, err
	}
	var result integrations.Integration
	err = pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		queries := p.queries.WithTx(transaction)
		configuration, err := json.Marshal(orEmptyConfiguration(request.Configuration))
		if err != nil {
			return fmt.Errorf("encoding configuration: %w", err)
		}

		var status pgtype.Text
		verified := request.Verification != nil && request.Verification.Status == integrations.StatusVerified
		grants := []string{}
		if request.Verification != nil {
			status = pgtype.Text{String: request.Verification.Status.String(), Valid: true}
			grants = verificationGrants(*request.Verification)
		}
		row, err := queries.CreateIntegration(ctx, dbgen.CreateIntegrationParams{
			IntegrationID: identityOrNew(request.ID), OrgID: organization,
			Provider: string(request.Provider), Name: request.Name, Configuration: configuration,
			RelayID:             pgtype.UUID{Bytes: request.RelayID, Valid: request.RelayID != uuid.Nil},
			WebhookSecretDigest: request.WebhookSecretDigest, CredentialSealed: request.CredentialSealed,
			VerificationStatus: status, Verified: verified, VerificationGrants: grants,
		})
		switch {
		case isForeignKeyViolation(err):
			return integrations.ErrCrossTenant
		case err != nil:
			return fmt.Errorf("creating an integration: %w", err)
		}
		created, err := integrationFromRow(row, nil)
		if err != nil {
			return fmt.Errorf("creating an integration: %w", err)
		}
		if request.Installation != nil {
			params, err := integrationInstallationParams(organization, created.ID, created.Provider, *request.Installation)
			if err != nil {
				return err
			}
			if err := installationError(queries.CreateIntegrationInstallation(ctx, params)); err != nil {
				return err
			}
			installed := *request.Installation
			created.Installation = &installed
		}

		result = created
		return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationCreated,
			audit.Target{Kind: audit.TargetIntegration, ID: created.ID.String()}, audit.Detail{
				"name":     created.Name,
				"provider": created.Provider,
			})
	})
	if err != nil {
		return integrations.Integration{}, err
	}
	return result, nil
}

func (p *Database) IntegrationByID(ctx context.Context, id uuid.UUID) (integrations.Integration, error) {
	row, err := p.queries.IntegrationByID(ctx, id)
	found, err := resolveIntegration(row.Integration, row.Installation, err)
	if errors.Is(err, integrations.ErrUnknown) {
		return integrations.Integration{}, err
	}
	if err != nil {
		return integrations.Integration{}, fmt.Errorf("resolving an integration: %w", err)
	}
	return found, nil
}

func (p *Database) Integration(
	ctx context.Context, organization uuid.UUID, id uuid.UUID,
) (integrations.Integration, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return integrations.Integration{}, err
	}
	row, err := p.queries.IntegrationByOrganization(ctx, dbgen.IntegrationByOrganizationParams{
		OrgID: organization, IntegrationID: id,
	})
	found, err := resolveIntegration(row.Integration, row.Installation, err)
	if errors.Is(err, integrations.ErrUnknown) {
		return integrations.Integration{}, err
	}
	if err != nil {
		return integrations.Integration{}, fmt.Errorf("reading an integration: %w", err)
	}
	return found, nil
}

func (p *Database) QueryIntegrations(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	query integrations.Query,
) (integrations.List, error) {
	if principal.Organization() != organization {
		return integrations.List{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return integrations.List{}, err
	}
	sortField := query.Sort
	descending := query.Descending
	if sortField == "" {
		sortField = "createdAt"
		descending = true
	}
	if sortField != "createdAt" {
		return integrations.List{}, fmt.Errorf("integration listing cannot order by %q", sortField)
	}
	scope := sortScope(sortField, descending)
	limit := pageLimit(query.Page.Limit)
	cursorAt, cursorID, err := decodeTimeSortCursor(query.Page.After, scope)
	if err != nil {
		return integrations.List{}, integrations.ErrBadCursor
	}

	arguments := []any{organization}
	predicates := []string{"org_id = $1", "NOT disconnected"}
	add := func(clause string, value any) {
		arguments = append(arguments, value)
		predicates = append(predicates, fmt.Sprintf(clause, len(arguments)))
	}

	if query.Provider != "" {
		add("provider = $%d", query.Provider)
	}
	if query.Relay != uuid.Nil {
		add("relay_id = $%d", query.Relay)
	}
	if query.Search != "" {
		add("name ILIKE '%%' || $%d || '%%'", query.Search)
	}
	if cursorID != nil {
		arguments = append(arguments, *cursorAt, *cursorID)
		comparison := ">"
		if descending {
			comparison = "<"
		}
		predicates = append(predicates, fmt.Sprintf(
			"(created_at, integration_id) %s ($%d, $%d)", comparison,
			len(arguments)-1, len(arguments)))
	}
	arguments = append(arguments, limit+1)
	direction := "ASC"
	if descending {
		direction = "DESC"
	}

	rows, err := pool.Query(ctx, fmt.Sprintf(`
		SELECT %s
		  FROM integration
		 WHERE %s
		 ORDER BY created_at %s, integration_id %s
		 LIMIT $%d`,
		integrationColumns, strings.Join(predicates, "\n   AND "), direction, direction,
		len(arguments)), arguments...)
	if err != nil {
		return integrations.List{}, fmt.Errorf("listing integrations: %w", err)
	}
	defer rows.Close()

	list := integrations.List{Integrations: make([]integrations.Integration, 0, limit)}
	for rows.Next() {
		integration, scanErr := scanIntegration(rows, organization)
		if scanErr != nil {
			return integrations.List{}, scanErr
		}
		if len(list.Integrations) == limit {
			last := list.Integrations[limit-1]
			list.Next = encodeTimeSortCursor(scope, last.CreatedAt, last.ID)
			break
		}
		list.Integrations = append(list.Integrations, integration)
	}
	if err = rows.Err(); err != nil {
		return integrations.List{}, fmt.Errorf("listing integrations: %w", err)
	}
	return list, nil
}

func (p *Database) UpdateIntegration(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	id uuid.UUID, update integrations.IntegrationUpdate,
) (integrations.Integration, error) {
	if principal.Organization() != organization {
		return integrations.Integration{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return integrations.Integration{}, err
	}
	var result integrations.Integration
	err = pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		queries := p.queries.WithTx(transaction)
		integration, err := lockIntegration(ctx, queries, organization, id)
		if err != nil {
			return err
		}
		configurationChanged := update.Configuration != nil && !reflect.DeepEqual(integration.Configuration, update.Configuration)
		if configurationChanged && len(integration.CredentialSealed) > 0 {
			return integrations.ErrCredentialRequired
		}
		var configuration []byte
		if update.Configuration != nil {
			configuration, err = json.Marshal(update.Configuration)
			if err != nil {
				return fmt.Errorf("encoding configuration: %w", err)
			}
		}
		row, err := queries.UpdateIntegration(ctx, dbgen.UpdateIntegrationParams{
			OrgID: organization, IntegrationID: id, Name: optionalIntegrationName(update.Name),
			Configuration: configuration, ConfigurationChanged: configurationChanged,
		})
		updated, err := resolveIntegration(row.Integration, row.Installation, err)
		switch {
		case errors.Is(err, integrations.ErrUnknown):
			return err
		case err != nil:
			return fmt.Errorf("updating an integration: %w", err)
		}
		result = updated
		return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationRevised,
			audit.Target{Kind: audit.TargetIntegration, ID: id.String()}, audit.Detail{
				"nameChanged":          integration.Name != updated.Name,
				"configurationChanged": !reflect.DeepEqual(integration.Configuration, updated.Configuration),
			})
	})
	if err != nil {
		return integrations.Integration{}, err
	}
	return result, nil
}

func (p *Database) DisconnectIntegration(
	ctx context.Context, principal authz.Principal, organization uuid.UUID, id uuid.UUID,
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
		params := dbgen.LockIntegrationForDisconnectParams{OrgID: organization, IntegrationID: id}
		disconnected, err := queries.LockIntegrationForDisconnect(ctx, params)
		if errors.Is(err, pgx.ErrNoRows) {
			return integrations.ErrUnknown
		}
		if err != nil {
			return err
		}
		target := audit.Target{Kind: audit.TargetIntegration, ID: id.String()}
		if disconnected {
			return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationDeleted,
				target, audit.Detail{"alreadyDisconnected": true})
		}
		if err := queries.MarkIntegrationDisconnected(ctx, dbgen.MarkIntegrationDisconnectedParams(params)); err != nil {
			return err
		}
		if err := queries.DeleteIntegrationInstallation(ctx, dbgen.DeleteIntegrationInstallationParams(params)); err != nil {
			return err
		}
		if err := queries.CancelIntegrationRelayJobs(ctx, dbgen.CancelIntegrationRelayJobsParams(params)); err != nil {
			return err
		}
		if err := queries.FailDisconnectedSlackReplies(ctx, dbgen.FailDisconnectedSlackRepliesParams(params)); err != nil {
			return err
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationDeleted,
			target, audit.Detail{"disconnected": true})
	})
}

func (p *Database) RotateIntegrationWebhookSecret(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	id uuid.UUID, digest []byte,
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
		changed, err := queries.RotateIntegrationWebhookSecret(ctx, dbgen.RotateIntegrationWebhookSecretParams{
			OrgID: organization, IntegrationID: id, WebhookSecretDigest: digest,
		})
		if err != nil {
			return fmt.Errorf("rotating a webhook secret: %w", err)
		}
		if changed == 0 {
			return integrations.ErrUnknown
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationSecretRotated,
			audit.Target{Kind: audit.TargetIntegration, ID: id.String()}, audit.Detail{"effect": "the previous webhook secret stopped working; there is no overlap window"})
	})
}

func (p *Database) ReplaceIntegrationCredential(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	expectedIntegration integrations.Integration, update integrations.IntegrationUpdate, sealed []byte,
	verification integrations.Verification, installed *integrations.Installation,
) (integrations.Integration, error) {
	id := expectedIntegration.ID
	if principal.Organization() != organization {
		return integrations.Integration{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return integrations.Integration{}, err
	}
	var result integrations.Integration
	err = pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		queries := p.queries.WithTx(transaction)
		var configuration []byte
		var err error
		if update.Configuration != nil {
			if configuration, err = json.Marshal(update.Configuration); err != nil {
				return fmt.Errorf("encoding configuration: %w", err)
			}
		}
		if err := checkExpectedIntegration(ctx, queries, organization, expectedIntegration); err != nil {
			return err
		}
		row, err := queries.ReplaceIntegrationCredential(ctx, dbgen.ReplaceIntegrationCredentialParams{
			OrgID: organization, IntegrationID: id, Name: optionalIntegrationName(update.Name),
			Configuration: configuration, CredentialSealed: sealed,
			VerificationStatus: pgtype.Text{String: verification.Status.String(), Valid: true},
			VerificationGrants: verificationGrants(verification),
		})
		replaced, err := resolveIntegration(row.Integration, row.Installation, err)
		switch {
		case errors.Is(err, integrations.ErrUnknown):
			return err
		case err != nil:
			return fmt.Errorf("replacing a credential: %w", err)
		}

		if installed != nil {
			params, err := integrationInstallationParams(organization, id, replaced.Provider, *installed)
			if err != nil {
				return err
			}
			if err := installationError(queries.ReplaceIntegrationInstallation(ctx, dbgen.ReplaceIntegrationInstallationParams(params))); err != nil {
				return err
			}
			copy := *installed
			replaced.Installation = &copy
		}
		result = replaced
		return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationCredentialReplaced,
			audit.Target{Kind: audit.TargetIntegration, ID: id.String()}, audit.Detail{"status": replaced.Status.String(), "note": verification.Note})
	})
	if err != nil {
		return integrations.Integration{}, err
	}
	return result, nil
}

func (p *Database) RecordIntegrationVerification(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	expectedIntegration integrations.Integration, verification integrations.Verification,
) (integrations.Integration, error) {
	id := expectedIntegration.ID
	if principal.Organization() != organization {
		return integrations.Integration{}, ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return integrations.Integration{}, err
	}
	var result integrations.Integration
	err = pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		queries := p.queries.WithTx(transaction)
		if err := checkExpectedIntegration(ctx, queries, organization, expectedIntegration); err != nil {
			return err
		}
		row, err := queries.RecordIntegrationVerification(ctx, dbgen.RecordIntegrationVerificationParams{
			OrgID: organization, IntegrationID: id,
			VerificationStatus: pgtype.Text{String: verification.Status.String(), Valid: true},
			VerificationGrants: verificationGrants(verification),
		})
		verified, err := resolveIntegration(row.Integration, row.Installation, err)
		if errors.Is(err, integrations.ErrUnknown) {
			return err
		}
		if err != nil {
			return fmt.Errorf("recording a verification: %w", err)
		}
		result = verified
		return recordMutationAudit(ctx, queries, principal, audit.ActionIntegrationVerified,
			audit.Target{Kind: audit.TargetIntegration, ID: id.String()}, audit.Detail{"status": verified.Status.String(), "note": verification.Note})
	})
	if err != nil {
		return integrations.Integration{}, err
	}
	return result, nil
}

func (p *Database) IntegrationRelayStatus(
	ctx context.Context, organization uuid.UUID, relayID uuid.UUID,
) (integrations.RelayStatus, error) {
	if relayID == uuid.Nil {
		return integrations.RelayStatus{}, nil
	}
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return integrations.RelayStatus{}, err
	}
	row, err := p.queries.IntegrationRelayStatus(ctx, dbgen.IntegrationRelayStatusParams{
		OrgID: organization, RegistrationID: relayID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.RelayStatus{}, nil
	}
	if err != nil {
		return integrations.RelayStatus{}, fmt.Errorf("reading a relay's status: %w", err)
	}
	if err := checkFiniteTimestamps(row.LastSeenAt, row.SessionEndedAt, row.RevokedAt); err != nil {
		return integrations.RelayStatus{}, fmt.Errorf("reading a relay's status: %w", err)
	}
	status := integrations.RelayStatus{Bound: true}
	if names, decodeErr := decodeCapabilityNames(row.Capabilities); decodeErr == nil {
		status.Capabilities = names
	}
	status.Connected = !row.RevokedAt.Valid && !row.SessionEndedAt.Valid && row.LastSeenAt.Valid &&
		time.Since(row.LastSeenAt.Time) <= LivenessAllowance
	return status, nil
}

const LivenessAllowance = 45 * time.Second

func decodeCapabilityNames(raw []byte) ([]string, error) {
	if len(raw) == 0 {
		return []string{}, nil
	}
	var attested []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &attested); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(attested))
	for _, one := range attested {
		if one.ID != "" {
			names = append(names, one.ID)
		}
	}
	return names, nil
}

func (p *Database) LastAcceptedDelivery(
	ctx context.Context, organization uuid.UUID, id uuid.UUID,
) (time.Time, error) {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return time.Time{}, err
	}
	last, err := p.queries.LastAcceptedDelivery(ctx, dbgen.LastAcceptedDeliveryParams{
		OrgID: organization, IntegrationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("reading the last accepted delivery: %w", err)
	}
	return last, nil
}

func scanIntegration(row pgx.Row, organization uuid.UUID) (integrations.Integration, error) {
	found := dbgen.Integration{OrgID: organization}
	var installation []byte
	if err := row.Scan(
		&found.IntegrationID, &found.Provider, &found.Name, &found.Configuration,
		&found.WebhookSecretDigest, &found.CredentialSealed, &found.RelayID, &found.VerificationStatus,
		&found.VerifiedAt, &found.VerificationGrants, &found.Disconnected, &found.CreatedAt, &installation,
	); err != nil {
		return integrations.Integration{}, err
	}
	return integrationFromRow(found, installation)
}

func resolveIntegration(row dbgen.Integration, installation []byte, err error) (integrations.Integration, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.Integration{}, integrations.ErrUnknown
	}
	if err != nil {
		return integrations.Integration{}, err
	}
	return integrationFromRow(row, installation)
}

func integrationFromRow(row dbgen.Integration, installation []byte) (integrations.Integration, error) {
	if err := checkFiniteTimestamps(row.VerifiedAt); err != nil {
		return integrations.Integration{}, fmt.Errorf("reading Integration verification time: %w", err)
	}
	found := integrations.Integration{
		ID: row.IntegrationID, OrgID: row.OrgID.String(), Provider: integrations.Provider(row.Provider),
		Name: row.Name, WebhookSecretDigest: row.WebhookSecretDigest, CredentialSealed: row.CredentialSealed,
		RelayID: uuid.UUID(row.RelayID.Bytes), Status: integrations.Status(row.VerificationStatus.String),
		VerifiedAt: row.VerifiedAt.Time, VerificationGrants: row.VerificationGrants,
		Disconnected: row.Disconnected, CreatedAt: row.CreatedAt,
	}
	if len(installation) > 0 {
		var installed integrations.Installation
		if err := json.Unmarshal(installation, &installed); err != nil {
			return integrations.Integration{}, fmt.Errorf("decoding integration installation: %w", err)
		}
		found.Installation = &installed
	}
	if len(row.Configuration) > 0 {
		if err := json.Unmarshal(row.Configuration, &found.Configuration); err != nil {
			return integrations.Integration{}, fmt.Errorf("decoding integration configuration: %w", err)
		}
	}
	if found.Configuration == nil {
		found.Configuration = map[string]any{}
	}
	return found, nil
}

func optionalIntegrationName(name *string) pgtype.Text {
	if name == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: *name, Valid: true}
}

func orEmptyConfiguration(configuration map[string]any) map[string]any {
	if configuration == nil {
		return map[string]any{}
	}
	return configuration
}

func verificationGrants(verification integrations.Verification) []string {
	if verification.Status != integrations.StatusVerified || verification.Grants == nil {
		return []string{}
	}
	return verification.Grants
}

func identityOrNew(id uuid.UUID) uuid.UUID {
	if id == uuid.Nil {
		return uuid.New()
	}
	return id
}

func nullableUUID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func (p *Database) RecordCredentialUnseal(
	ctx context.Context, organization uuid.UUID, id uuid.UUID, purpose string,
) error {
	return p.RecordEvent(ctx, organization, audit.Event{
		Organization: organization.String(),
		Actor:        audit.System("control-plane"),
		Action:       audit.ActionIntegrationCredentialUnsealed,
		Target:       audit.Target{Kind: audit.TargetIntegration, ID: id.String()},
		Outcome:      audit.OutcomeAllowed,
		Detail:       audit.Detail{"purpose": purpose},
	})
}

func lockIntegration(ctx context.Context, queries *dbgen.Queries, organization, id uuid.UUID) (integrations.Integration, error) {
	row, err := queries.LockIntegration(ctx, dbgen.LockIntegrationParams{
		OrgID: organization, IntegrationID: id,
	})
	integration, err := resolveIntegration(row.Integration, row.Installation, err)
	if err != nil {
		return integrations.Integration{}, err
	}
	if integration.Disconnected {
		return integrations.Integration{}, integrations.ErrDisconnected
	}
	return integration, nil
}

// Lock the checked access settings until the mutation and its audit record commit.
func checkExpectedIntegration(ctx context.Context, queries *dbgen.Queries, organization uuid.UUID, expectedIntegration integrations.Integration) error {
	integration, err := lockIntegration(ctx, queries, organization, expectedIntegration.ID)
	if err != nil {
		return err
	}
	if integration.Status != expectedIntegration.Status || !integration.VerifiedAt.Equal(expectedIntegration.VerifiedAt) ||
		!reflect.DeepEqual(integration.VerificationGrants, expectedIntegration.VerificationGrants) ||
		!bytes.Equal(integration.WebhookSecretDigest, expectedIntegration.WebhookSecretDigest) ||
		integration.Disconnected != expectedIntegration.Disconnected || integration.RelayID != expectedIntegration.RelayID ||
		!bytes.Equal(integration.CredentialSealed, expectedIntegration.CredentialSealed) ||
		!reflect.DeepEqual(integration.Configuration, expectedIntegration.Configuration) ||
		!reflect.DeepEqual(integration.Installation, expectedIntegration.Installation) {
		return integrations.ErrConflict
	}
	return nil
}

// Serialize database admission with Disconnect without retaining locks during provider calls.
func (p *Database) lockActiveIntegration(ctx context.Context, transaction pgx.Tx, organization, id uuid.UUID) error {
	disconnected, err := p.queries.WithTx(transaction).LockActiveIntegration(ctx, dbgen.LockActiveIntegrationParams{
		OrgID: organization, IntegrationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.ErrUnknown
	}
	if err != nil {
		return err
	}
	if disconnected {
		return integrations.ErrDisconnected
	}
	return nil
}
