package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

func (p *Database) StartConnectFlow(
	ctx context.Context, organization uuid.UUID, flow integrations.ConnectFlow,
	state string,
) error {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return err
	}
	digest := sha256.Sum256([]byte(state))
	if err := p.queries.ClearExpiredConnectFlows(ctx); err != nil {
		return fmt.Errorf("clearing spent connect flows: %w", err)
	}
	if err := p.queries.CreateConnectFlow(ctx, dbgen.CreateConnectFlowParams{
		OrgID: organization, Provider: string(flow.Provider), Principal: flow.Principal,
		StateDigest: digest[:], ReturnTo: flow.ReturnTo, ExpiresAt: flow.ExpiresAt,
	}); err != nil {
		return fmt.Errorf("starting a connect flow: %w", err)
	}
	return nil
}

func (p *Database) RedeemConnectFlow(ctx context.Context, state string) (integrations.ConnectFlow, error) {
	digest := sha256.Sum256([]byte(state))
	row, err := p.queries.RedeemConnectFlow(ctx, digest[:])
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.ConnectFlow{}, integrations.ErrConnectFlowUnknown
	}
	if err != nil {
		return integrations.ConnectFlow{}, fmt.Errorf("redeeming a connect flow: %w", err)
	}
	return integrations.ConnectFlow{
		Organization: row.OrgID.String(), Provider: integrations.Provider(row.Provider),
		Principal: row.Principal, ReturnTo: row.ReturnTo, ExpiresAt: row.ExpiresAt,
	}, nil
}

func (p *Database) IntegrationByInstallation(
	ctx context.Context, provider integrations.Provider, key integrations.InstallationKey,
) (integrations.Integration, integrations.Installation, error) {
	if !key.Complete() {
		return integrations.Integration{}, integrations.Installation{}, integrations.ErrUnknown
	}
	row, err := p.queries.FindIntegrationInstallation(ctx, dbgen.FindIntegrationInstallationParams{
		Provider: string(provider), InstallationKey: []string(key),
	})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return integrations.Integration{}, integrations.Installation{}, integrations.ErrUnknown
	case err != nil:
		return integrations.Integration{}, integrations.Installation{},
			fmt.Errorf("resolving an integration installation: %w", err)
	}
	integration, err := p.Integration(ctx, row.OrgID, row.IntegrationID)
	if err != nil {
		return integrations.Integration{}, integrations.Installation{}, err
	}
	return integration, integrations.Installation{
		Key: integrations.InstallationKey(row.InstallationKey), ProviderActorID: row.ProviderActorID.String,
	}, nil
}

func integrationInstallationParams(
	organization, id uuid.UUID, provider integrations.Provider, installed integrations.Installation,
) (dbgen.CreateIntegrationInstallationParams, error) {
	if !installed.Key.Complete() {
		return dbgen.CreateIntegrationInstallationParams{},
			fmt.Errorf("%w: an installation key must contain only non-empty values", integrations.ErrInvalidInstallation)
	}
	return dbgen.CreateIntegrationInstallationParams{
		OrgID: organization, IntegrationID: id, Provider: string(provider),
		InstallationKey: []string(installed.Key),
		ProviderActorID: pgtype.Text{String: installed.ProviderActorID, Valid: installed.ProviderActorID != ""},
	}, nil
}

func installationError(err error) error {
	switch {
	case isUniqueViolation(err, "integration_installation_provider_key_unique"):
		return integrations.ErrInstallationTaken
	case err != nil:
		return fmt.Errorf("recording an integration installation: %w", err)
	}
	return nil
}
