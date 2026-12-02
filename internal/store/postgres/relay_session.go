package storage

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (p *Database) RelaySessionOpened(
	ctx context.Context, organization uuid.UUID, registration, session uuid.UUID,
	peer string,
) error {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return err
	}
	if _, err = pool.Exec(ctx, `
		UPDATE relay_registration
		   SET session_id         = $3,
		       session_started_at = now(),
		       session_ended_at   = NULL,
		       last_seen_at       = now(),
		       session_peer       = $4
		 WHERE org_id = $1 AND registration_id = $2`,
		organization, registration, session, boundedPeer(peer)); err != nil {
		return fmt.Errorf("recording a relay session: %w", err)
	}
	return nil
}

func (p *Database) RelaySessionHeard(
	ctx context.Context, organization uuid.UUID, registration, session uuid.UUID,
) error {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return err
	}
	if _, err = pool.Exec(ctx, `
		UPDATE relay_registration
		   SET last_seen_at = now()
		 WHERE org_id = $1 AND registration_id = $2 AND session_id = $3`,
		organization, registration, session); err != nil {
		return fmt.Errorf("recording that a relay was heard: %w", err)
	}
	return nil
}

func (p *Database) RelaySessionClosed(
	ctx context.Context, organization uuid.UUID, registration, session uuid.UUID,
) error {
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return err
	}
	if _, err = pool.Exec(ctx, `
		UPDATE relay_registration
		   SET session_ended_at = now()
		 WHERE org_id = $1 AND registration_id = $2 AND session_id = $3
		   AND session_ended_at IS NULL`,
		organization, registration, session); err != nil {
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
