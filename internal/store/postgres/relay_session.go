package storage

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) RelaySessionOpened(
	ctx context.Context, organization uuid.UUID, registration, session uuid.UUID,
	peer string,
) error {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return err
	}
	if err := p.queries.RecordRelaySessionOpened(ctx, dbgen.RecordRelaySessionOpenedParams{
		OrgID:          organization,
		RegistrationID: registration,
		SessionID:      session,
		SessionPeer:    boundedPeer(peer),
	}); err != nil {
		return fmt.Errorf("recording a relay session: %w", err)
	}
	return nil
}

func (p *Database) RelaySessionHeard(
	ctx context.Context, organization uuid.UUID, registration, session uuid.UUID,
) error {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return err
	}
	if err := p.queries.RecordRelaySessionHeard(ctx, dbgen.RecordRelaySessionHeardParams{
		OrgID: organization, RegistrationID: registration, SessionID: session,
	}); err != nil {
		return fmt.Errorf("recording that a relay was heard: %w", err)
	}
	return nil
}

func (p *Database) RelaySessionClosed(
	ctx context.Context, organization uuid.UUID, registration, session uuid.UUID,
) error {
	if _, err := p.poolAfterOrganizationValidation(organization); err != nil {
		return err
	}
	if err := p.queries.RecordRelaySessionClosed(ctx, dbgen.RecordRelaySessionClosedParams{
		OrgID: organization, RegistrationID: registration, SessionID: session,
	}); err != nil {
		return fmt.Errorf("recording the end of a relay session: %w", err)
	}
	return nil
}

func boundedPeer(peer string) string {
	const most = 256
	if len(peer) > most {
		return peer[:most]
	}
	return peer
}
