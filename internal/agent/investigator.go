package agent

import (
	"context"
	"errors"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func (r claimedReply) runInvestigator(
	processCtx, leaseCtx, runCtx context.Context,
	input func(context.Context) (string, error),
	checkpoint *agent.AgentState,
) error {
	if r.recovering && (completedReply(checkpoint) || limitedReply(checkpoint)) {
		return finishInvestigation(runCtx, leaseCtx, r.db, r.org, r.execution, r.runtime, r.recoveredUsage)
	}
	if input == nil {
		input = func(ctx context.Context) (string, error) {
			return r.db.AgentInvestigationInput(ctx, r.org, r.execution)
		}
	}
	// Reserve one bounded provider request for the structured Conclusion.
	deadline, _ := runCtx.Deadline()
	reasonCtx, cancel := context.WithDeadline(runCtx, deadline.Add(-modelRequestTimeout))
	defer cancel()
	terminal, usage, err := r.runNativeReply(processCtx, leaseCtx, reasonCtx, cancel, func(ctx context.Context) (*message.Msg, error) {
		text, err := input(ctx)
		return message.UserMsg("user", text), err
	}, nil, nil)
	if terminal == nil {
		return err
	}
	if limitedReply(terminal) {
		r.execution.TerminalReason = "iteration_limit"
	}
	return finishInvestigation(runCtx, leaseCtx, r.db, r.org, r.execution, r.runtime, usage)
}

func finishInvestigation(runCtx, leaseCtx context.Context, db *storage.Database, org uuid.UUID,
	execution storage.AgentExecution, runtime *agent.UnifiedAgent, usage investigation.Usage,
) error {
	if err := db.AuthorizeInvestigationReport(runCtx, org, execution); err != nil {
		if errors.Is(err, authz.ErrNotAMember) || errors.Is(err, conversation.ErrUnknown) ||
			errors.Is(err, storage.ErrAgentToolRunUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			execution.TerminalReason = failureReason(runCtx, err)
			return failAgentExecution(leaseCtx, db, org, execution, usage)
		}
		return err
	}
	instructions := ConclusionInstructions
	if execution.TerminalReason == "iteration_limit" {
		instructions += "\nThe iteration limit was reached. Report only an inconclusive result with verified evidence and no cause."
	}
	instruction := message.UserMsg("operator", instructions)
	if err := runtime.Observe(runCtx, []*message.Msg{instruction}); err != nil {
		return failAgentExecution(leaseCtx, db, org, execution, usage)
	}
	report, err := runtime.GenerateStructuredResponseWithUsage(runCtx, investigation.ConclusionSchema())
	if leaseCtx.Err() != nil {
		return context.Cause(leaseCtx)
	}
	if report != nil && report.Usage != nil {
		usage.InputTokens += int64(report.Usage.EffectiveInputTokens())
		usage.OutputTokens += int64(report.Usage.OutputTokens)
	}
	if err != nil || report == nil {
		execution.TerminalReason = failureReason(runCtx, err)
		return failAgentExecution(leaseCtx, db, org, execution, usage)
	}
	conclusion, err := investigation.ParseConclusion(report.Output)
	if err != nil {
		if execution.TerminalReason == "" {
			execution.TerminalReason = "invalid_conclusion"
		}
		return failAgentExecution(leaseCtx, db, org, execution, usage)
	}

	if execution.TerminalReason == "iteration_limit" {
		if conclusion.Status != investigation.Inconclusive {
			return failAgentExecution(leaseCtx, db, org, execution, usage)
		}
		conclusion.Limitations = append(conclusion.Limitations, investigation.Limitation{Statement: "The iteration limit was reached."})
	}
	err = db.FinishAgentExecution(leaseCtx, org, execution, executionstate.Completed,
		"", &conclusion, usage)
	if errors.Is(err, storage.ErrAgentEvidenceUnavailable) || errors.Is(err, investigation.ErrInvalidConclusion) ||
		errors.Is(err, authz.ErrNotAMember) || errors.Is(err, storage.ErrAgentToolRunUnavailable) {
		if execution.TerminalReason == "" {
			execution.TerminalReason = "invalid_conclusion"
		}
		return failAgentExecution(leaseCtx, db, org, execution, usage)
	}
	return err
}
