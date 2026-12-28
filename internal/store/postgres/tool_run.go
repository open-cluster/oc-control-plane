package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
	observability "github.com/open-cluster/oc-control-plane/internal/telemetry"
)

const maxToolRunArgumentsBytes = 64 << 10

var (
	ErrAgentToolRunUnavailable = errors.New("agent Tool Run is unavailable")
	errConversationOrigin      = errors.New("conversation provider origin is missing or inconsistent")
)

// AgentToolAccess is the Integration and source authorized for one read.
type AgentToolAccess struct {
	Integration integrations.Integration
	Origin      *investigation.ConversationOrigin
}

// AgentToolScope revalidates the accepted input's authority under the current execution lease.
func (p *Database) AgentToolScope(
	ctx context.Context, org uuid.UUID, execution AgentExecution,
) (conversation.Window, *investigation.ConversationOrigin, error) {
	var window conversation.Window
	var origin *investigation.ConversationOrigin
	err := p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		var err error
		window, origin, err = agentToolScope(ctx, p.queries.WithTx(tx), org, execution)
		return err
	})
	return window, origin, err
}

func agentToolScope(
	ctx context.Context, queries *dbgen.Queries, org uuid.UUID, execution AgentExecution,
) (conversation.Window, *investigation.ConversationOrigin, error) {
	var window conversation.Window
	if execution.InvestigationID != uuid.Nil {
		row, err := queries.InvestigationToolScope(ctx, dbgen.InvestigationToolScopeParams{
			OrgID: org, InvestigationID: execution.InvestigationID,
		})
		if err != nil {
			return window, nil, err
		}
		window = conversation.Window{From: row.WindowFrom, Until: row.WindowUntil}
		if row.AutomaticIncident {
			return window, nil, nil
		}
		return window, nil, authorizeAgentActor(ctx, queries, org, authz.InvestigationOpen, uuid.UUID(row.RequestedBy.Bytes).String())
	}
	row, err := queries.ConversationToolScope(ctx, dbgen.ConversationToolScopeParams{
		OrgID:           org,
		ConversationID:  execution.ConversationID,
		MessageSequence: execution.MessageSequence,
		Role:            int16(conversation.RoleUser),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return window, nil, ErrAgentToolRunUnavailable
		}
		return window, nil, err
	}
	window = conversation.Window{From: row.WindowFrom, Until: row.WindowUntil}
	origin, err := conversationOrigin(ctx, queries, org, execution.ConversationID)
	if errors.Is(err, errConversationOrigin) || (origin != nil && (row.AuthorID == "" || row.ProviderMessageID == "")) {
		return window, nil, ErrAgentToolRunUnavailable
	}
	if err != nil || origin != nil {
		return window, origin, err
	}
	return window, nil, authorizeAgentActor(ctx, queries, org, authz.ConversationWrite, row.AuthorID)
}

func authorizeAgentActor(ctx context.Context, queries *dbgen.Queries, org uuid.UUID, allowed authz.Permission, author string) error {
	user, err := uuid.Parse(author)
	if err != nil || user == uuid.Nil {
		return authz.ErrNotAMember
	}
	name, err := queries.LockAgentToolMembership(ctx, dbgen.LockAgentToolMembershipParams{
		OrgID: org, UserID: user,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return authz.ErrNotAMember
	}
	if err != nil {
		return err
	}
	role, known := authz.ParseRole(name)
	if !known || !role.Grants(allowed) {
		return authz.ErrNotAMember
	}
	return nil
}

func checkAgentToolAccess(ctx context.Context, queries *dbgen.Queries, org uuid.UUID, execution AgentExecution, id uuid.UUID, access *AgentToolAccess) error {
	if access == nil {
		return nil
	}
	if id != access.Integration.ID {
		return ErrAgentToolRunUnavailable
	}
	if access.Origin != nil && access.Origin.IntegrationID != id {
		// A Slack-origin read can use another provider. Fence both Integrations in the same order.
		locked, err := queries.LockToolSourceIntegrations(ctx, dbgen.LockToolSourceIntegrationsParams{
			OrgID:               org,
			IntegrationID:       id,
			OriginIntegrationID: access.Origin.IntegrationID,
		})
		if err != nil {
			return err
		}
		if locked != 2 {
			return ErrAgentToolRunUnavailable
		}
	}
	_, origin, err := agentToolScope(ctx, queries, org, execution)
	if err != nil {
		return err
	}
	if (origin == nil) != (access.Origin == nil) || (origin != nil && *origin != *access.Origin) {
		return ErrAgentToolRunUnavailable
	}
	return checkExpectedIntegration(ctx, queries, org, access.Integration)
}

// BeginAgentToolRun records the approved, bounded input before dispatch assigns work to a provider.
// Native Integration dispatch supplies its current access snapshot.
func (p *Database) BeginAgentToolRun(
	ctx context.Context, org uuid.UUID, execution AgentExecution, run investigation.ToolRun, access *AgentToolAccess,
) (uuid.UUID, error) {
	arguments, err := json.Marshal(orEmptyConfiguration(run.Arguments))
	if err != nil {
		return uuid.Nil, fmt.Errorf("encoding a Tool Run's arguments: %w", err)
	}
	if len(arguments) > maxToolRunArgumentsBytes {
		return uuid.Nil, errors.New("tool run arguments exceed their storage bound")
	}
	id := uuid.New()
	err = p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if err := checkAgentToolAccess(ctx, queries, org, execution, run.IntegrationID, access); err != nil {
			return err
		}
		return queries.BeginAgentToolRun(ctx, dbgen.BeginAgentToolRunParams{
			OrgID:         org,
			ToolRunID:     id,
			ExecutionID:   execution.ID,
			IntegrationID: optionalUUID(run.IntegrationID),
			Tool:          run.Tool,
			Purpose:       run.Purpose,
			Arguments:     arguments,
			WindowFrom:    run.WindowFrom,
			WindowUntil:   run.WindowUntil,
		})
	})
	if err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// CompleteAgentToolRun writes a prepared observation once under the execution's current lease.
func (p *Database) CompleteAgentToolRun(
	ctx context.Context, org uuid.UUID, execution AgentExecution, run investigation.ToolRun, access *AgentToolAccess,
) error {
	if run.ObservationText != nil && len(*run.ObservationText) > investigation.MaxToolObservationBytes {
		return errors.New("tool run observation exceeds its storage bound")
	}
	sources, err := json.Marshal(orEmptyStrings(run.Sources))
	if err != nil {
		return fmt.Errorf("encoding a Tool Run's sources: %w", err)
	}
	return p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if run.Outcome == investigation.RunSucceeded {
			if err := checkAgentToolAccess(ctx, queries, org, execution, run.IntegrationID, access); err != nil {
				return err
			}
		}
		var observation pgtype.Text
		if run.ObservationText != nil {
			observation = pgtype.Text{String: *run.ObservationText, Valid: true}
		}
		var windowApplied pgtype.Bool
		if run.WindowApplied != nil {
			windowApplied = pgtype.Bool{Bool: *run.WindowApplied, Valid: true}
		}
		written, err := queries.CompleteAgentToolRun(ctx, dbgen.CompleteAgentToolRunParams{
			OrgID:           org,
			ExecutionID:     execution.ID,
			ToolRunID:       run.ID,
			Outcome:         int16(run.Outcome),
			Truncated:       run.Truncated,
			Summary:         run.Summary,
			Sources:         sources,
			Error:           run.Error,
			ObservationText: observation,
			ModelClipped:    run.ModelClipped,
			WindowApplied:   windowApplied,
			WindowFrom:      run.WindowFrom,
			WindowUntil:     run.WindowUntil,
		})
		if err == nil && written != 1 {
			return ErrAgentToolRunUnavailable
		}
		return err
	})
}

const interruptedToolRunReason = investigation.InterruptedToolRunReason

// Count only transitions committed by the surrounding transaction.
type executionTransitions struct {
	cancelled, interrupted int64
}

func (changes executionTransitions) record(ctx context.Context) {
	observability.ExecutionTransitions(ctx, changes.cancelled, changes.interrupted)
}

func (changes *executionTransitions) interruptAgentToolRuns(ctx context.Context, queries *dbgen.Queries, org, executionID uuid.UUID) error {
	// A later claim can replay the read but must allocate a new attempt.
	count, err := queries.InterruptAgentToolRuns(ctx, dbgen.InterruptAgentToolRunsParams{
		OrgID:           org,
		ExecutionID:     executionID,
		FailedOutcome:   int16(investigation.RunFailed),
		PendingStatus:   int16(JobPending),
		LeasedStatus:    int16(JobLeased),
		CancelledStatus: int16(JobCancelled),
		Error:           interruptedToolRunReason,
	})
	changes.interrupted += count
	return err
}

func conversationOrigin(ctx context.Context, queries *dbgen.Queries, organization, id uuid.UUID) (*investigation.ConversationOrigin, error) {
	row, err := queries.ConversationOrigin(ctx, dbgen.ConversationOriginParams{
		OrgID: organization, ConversationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, conversation.ErrUnknown
	}
	if err != nil {
		return nil, fmt.Errorf("reading Conversation origin: %w", err)
	}
	source := conversation.Source(row.Source)
	if source == conversation.SourceWeb && !row.IntegrationID.Valid && row.Channel == "" && row.Thread == "" {
		return nil, nil
	}
	integrationID := uuid.UUID(row.IntegrationID.Bytes)
	if source != conversation.SourceSlack || !row.IntegrationID.Valid || integrationID == uuid.Nil || row.Channel == "" || row.Thread == "" {
		return nil, errConversationOrigin
	}
	return &investigation.ConversationOrigin{
		IntegrationID: integrationID,
		Channel:       row.Channel,
		Thread:        row.Thread,
	}, nil
}
