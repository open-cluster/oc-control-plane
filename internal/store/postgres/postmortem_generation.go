package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/incident"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

const PostmortemGenerationQueue = "postmortem_generation"
const failedPostmortemGeneration = "postmortem generation could not be completed"

type PostmortemGenerationJob struct {
	OrgID       uuid.UUID `json:"orgId"`
	IncidentID  uuid.UUID `json:"incidentId"`
	OperationID uuid.UUID `json:"operationId"`
}

func (PostmortemGenerationJob) Kind() string { return "postmortem_generation" }

func (PostmortemGenerationJob) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: PostmortemGenerationQueue, MaxAttempts: 3}
}

func (p *Database) QueuePostmortemGeneration(
	ctx context.Context, actor authz.Principal, org, incidentID, id uuid.UUID, regenerate bool, human postmortem.HumanInput,
) (postmortem.Generation, error) {
	if actor.Organization() != org || !actor.HavePermission(authz.PostmortemWrite) {
		return postmortem.Generation{}, authz.ErrNotAMember
	}
	input, err := json.Marshal(human)
	if err != nil {
		return postmortem.Generation{}, err
	}
	if len(input) > 32*1024 {
		return postmortem.Generation{}, postmortem.ErrSnapshotTooLarge
	}
	mode := byte(0)
	if regenerate {
		mode = 1
	}
	digest := sha256.Sum256(append([]byte{mode}, input...))
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return postmortem.Generation{}, err
	}

	var operation postmortem.Generation
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if err := authorizeAgentActor(ctx, queries, org, authz.PostmortemWrite, actor.UserID().String()); err != nil {
			return err
		}
		eligible, err := lockPostmortemIncident(ctx, queries, org, incidentID)
		if err != nil {
			return err
		}

		existing, err := queries.GetPostmortemRequest(ctx, dbgen.GetPostmortemRequestParams{
			OrgID: org, IncidentID: incidentID, OperationID: id,
		})
		if err == nil {
			if existing.UserID != actor.UserID() || !bytes.Equal(existing.InputDigest, digest[:]) {
				return postmortem.ErrGenerationConflict
			}
			operation, err = readPostmortemOperation(ctx, tx, org, incidentID, id)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !eligible {
			return postmortem.ErrNotEligible
		}
		// River owns the job schema and applies its migrations separately from sqlc.
		var pending bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM postmortem_generation g JOIN river_job j ON j.id = g.job_id
			WHERE g.org_id = $1 AND g.incident_id = $2 AND g.outcome = ''
			  AND j.state IN ('available', 'pending', 'running', 'scheduled', 'retryable'))`,
			org, incidentID).Scan(&pending); err != nil {
			return err
		}
		if pending {
			return postmortem.ErrGenerationConflict
		}

		current, err := readWebPostmortem(ctx, queries, org, incidentID, false)
		switch {
		case regenerate && err != nil:
			return err
		case !regenerate && err == nil:
			return postmortem.ErrAlreadyExists
		case err != nil && !errors.Is(err, postmortem.ErrUnknown):
			return err
		}
		if regenerate && !current.CanRegenerate() {
			return postmortem.ErrLegacyDocument
		}
		if p.river == nil {
			return postmortem.ErrGenerationUnavailable
		}

		job, err := p.river.InsertTx(ctx, tx, PostmortemGenerationJob{OrgID: org, IncidentID: incidentID, OperationID: id}, nil)
		if err != nil {
			return err
		}
		err = queries.InsertPostmortemGeneration(ctx, dbgen.InsertPostmortemGenerationParams{
			OrgID: org, IncidentID: incidentID, OperationID: id, UserID: actor.UserID(),
			SessionID: actor.SessionID(), SourceAddress: actor.SourceAddress(), RequestID: actor.RequestID(),
			ExpectedRevision: int32(current.Revision), ExpectedStatus: string(current.Status),
			HumanInput: input, InputDigest: digest[:], JobID: job.Job.ID,
		})
		if err == nil {
			operation = postmortem.Generation{OperationID: id, Status: "queued"}
		}
		return err
	})
	return operation, err
}

func lockPostmortemIncident(ctx context.Context, queries *dbgen.Queries, org, incidentID uuid.UUID) (bool, error) {
	eligible, err := queries.LockPostmortemIncident(ctx, dbgen.LockPostmortemIncidentParams{
		OrgID: org, IncidentID: incidentID, ResolvedStatus: int16(incident.StatusResolved),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, postmortem.ErrUnknown
	}
	return eligible, err
}

func (p *Database) PostmortemGeneration(ctx context.Context, org, incidentID, id uuid.UUID) (postmortem.Generation, error) {
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return postmortem.Generation{}, err
	}
	return readPostmortemOperation(ctx, pool, org, incidentID, id)
}

func readPostmortemOperation(ctx context.Context, queries querier, org, incidentID, id uuid.UUID) (postmortem.Generation, error) {
	operation := postmortem.Generation{OperationID: id}
	err := queries.QueryRow(ctx, `SELECT
		CASE WHEN g.outcome <> '' THEN g.outcome
		     WHEN j.state = 'running' THEN 'running'
		     WHEN j.state IN ('available', 'pending', 'scheduled', 'retryable') THEN 'queued'
		     ELSE 'failed' END,
		g.revision, g.error_message
	FROM postmortem_generation g LEFT JOIN river_job j ON j.id = g.job_id
	WHERE g.org_id = $1 AND g.incident_id = $2 AND g.operation_id = $3`,
		org, incidentID, id).Scan(&operation.Status, &operation.Revision, &operation.Error)
	if errors.Is(err, pgx.ErrNoRows) {
		return postmortem.Generation{}, postmortem.ErrUnknown
	}
	if operation.Status == "failed" && operation.Error == "" {
		operation.Error = failedPostmortemGeneration
	}
	return operation, err
}

type postmortemGenerationStore struct {
	*Database
	job              *river.Job[PostmortemGenerationJob]
	expectedRevision int
	expectedStatus   postmortem.Status
}

func (p *Database) RunPostmortemGeneration(
	ctx context.Context, org uuid.UUID, job *river.Job[PostmortemGenerationJob], generate postmortem.DraftGenerator,
) error {
	args := job.Args
	if org != args.OrgID || org == uuid.Nil {
		return authz.ErrNotAMember
	}
	store := postmortemGenerationStore{Database: p, job: job}
	var actor authz.Principal
	var input []byte
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := store.lockAttempt(ctx, tx); err != nil {
			return err
		}
		queries := p.queries.WithTx(tx)
		intent, err := queries.GetPendingPostmortemGeneration(ctx, dbgen.GetPendingPostmortemGenerationParams{
			OrgID: org, IncidentID: args.IncidentID, OperationID: args.OperationID, JobID: job.ID,
		})
		if err != nil {
			return err
		}
		store.expectedRevision, store.expectedStatus = int(intent.ExpectedRevision), postmortem.Status(intent.ExpectedStatus)
		input = intent.HumanInput
		actor, err = store.generationActor(ctx, queries)
		return err
	})
	if err == nil {
		var human postmortem.HumanInput
		if err := json.Unmarshal(input, &human); err != nil {
			return err
		}
		service := postmortem.Service{Store: store, Draft: generate}
		if store.expectedRevision != 0 {
			_, err = service.Regenerate(ctx, actor, args.OrgID, args.IncidentID, human)
		} else {
			_, err = service.Generate(ctx, actor, args.OrgID, args.IncidentID, human)
		}
	}
	if note := postmortemGenerationFailure(err); note != "" {
		return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
			if err := store.lockAttempt(ctx, tx); err != nil {
				return err
			}
			return store.complete(ctx, tx, "failed", 0, note)
		})
	}
	return err
}

func (s postmortemGenerationStore) Postmortem(ctx context.Context, org, incidentID uuid.UUID) (postmortem.Postmortem, error) {
	current, err := s.Database.Postmortem(ctx, org, incidentID)
	if s.expectedRevision != 0 && (errors.Is(err, postmortem.ErrUnknown) ||
		err == nil && (current.Revision != s.expectedRevision || current.Status != s.expectedStatus)) {
		return postmortem.Postmortem{}, postmortem.ErrRevisionChanged
	}
	return current, err
}

func (s postmortemGenerationStore) CreateDraft(
	ctx context.Context, _ authz.Principal, org uuid.UUID, draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	return s.publish(ctx, func(tx pgx.Tx, currentActor authz.Principal) (postmortem.Postmortem, error) {
		return s.createPostmortemDraft(ctx, tx, currentActor, org, draft, sourceIDs)
	})
}

func (s postmortemGenerationStore) ReplaceDraft(
	ctx context.Context, _ authz.Principal, org uuid.UUID, status postmortem.Status, draft postmortem.Postmortem, sourceIDs []uuid.UUID,
) (postmortem.Postmortem, error) {
	return s.publish(ctx, func(tx pgx.Tx, currentActor authz.Principal) (postmortem.Postmortem, error) {
		return s.replacePostmortemDraft(ctx, tx, currentActor, org, status, draft, sourceIDs)
	})
}

func (s postmortemGenerationStore) publish(
	ctx context.Context, save func(pgx.Tx, authz.Principal) (postmortem.Postmortem, error),
) (postmortem.Postmortem, error) {
	var result postmortem.Postmortem
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := s.lockAttempt(ctx, tx); err != nil {
			return err
		}
		queries := s.queries.WithTx(tx)
		actor, err := s.generationActor(ctx, queries)
		if err != nil {
			return err
		}
		args := s.job.Args
		eligible, err := lockPostmortemIncident(ctx, queries, args.OrgID, args.IncidentID)
		if err != nil {
			return err
		}
		if !eligible {
			return postmortem.ErrNotEligible
		}
		result, err = save(tx, actor)
		if err != nil {
			return err
		}
		return s.complete(ctx, tx, "completed", result.Revision, "")
	})
	return result, err
}

func (s postmortemGenerationStore) generationActor(ctx context.Context, queries *dbgen.Queries) (authz.Principal, error) {
	args := s.job.Args
	requester, err := queries.LockPostmortemRequester(ctx, dbgen.LockPostmortemRequesterParams{
		OrgID: args.OrgID, IncidentID: args.IncidentID, OperationID: args.OperationID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return authz.Principal{}, authz.ErrNotAMember
	}
	if err != nil {
		return authz.Principal{}, err
	}
	role := authz.Role(requester.Role)
	if !role.Grants(authz.PostmortemWrite) {
		return authz.Principal{}, authz.ErrNotAMember
	}
	actor, err := authz.NewPrincipal(requester.UserID, requester.SessionID, requester.DisplayName, requester.Email,
		authz.Membership{Organization: args.OrgID, Role: role})
	return actor.WithRequest(requester.SourceAddress, requester.RequestID), err
}

func (s postmortemGenerationStore) lockAttempt(ctx context.Context, tx pgx.Tx) error {
	var attempt int
	err := tx.QueryRow(ctx, `SELECT attempt FROM river_job
		WHERE id = $1 AND state = 'running' FOR UPDATE`, s.job.ID).Scan(&attempt)
	if err != nil {
		return err
	}
	if attempt != s.job.Attempt {
		return errors.New("postmortem generation attempt no longer owns the job")
	}
	return nil
}

func (s postmortemGenerationStore) complete(ctx context.Context, tx pgx.Tx, status string, revision int, note string) error {
	args := s.job.Args
	rows, err := s.queries.WithTx(tx).FinishPostmortemGeneration(ctx, dbgen.FinishPostmortemGenerationParams{
		OrgID: args.OrgID, IncidentID: args.IncidentID, OperationID: args.OperationID,
		JobID: s.job.ID, Outcome: status, Revision: int32(revision), ErrorMessage: note,
	})
	if err != nil {
		return err
	}
	if rows != 1 {
		return postmortem.ErrGenerationConflict
	}
	_, err = river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, s.job)
	return err
}

// FailAbandonedPostmortemGenerations marks operations failed and clears their input
// when their River job can no longer run.
func (p *Database) FailAbandonedPostmortemGenerations(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, `WITH abandoned AS (
		SELECT g.org_id, g.incident_id, g.operation_id
		FROM postmortem_generation g
		WHERE g.outcome = '' AND NOT EXISTS (
			SELECT 1 FROM river_job j WHERE j.id = g.job_id
			AND j.state IN ('available', 'pending', 'running', 'scheduled', 'retryable')
		)
		ORDER BY g.org_id, g.incident_id, g.operation_id
		LIMIT 1000 FOR UPDATE OF g SKIP LOCKED
	)
	UPDATE postmortem_generation g SET outcome = 'failed', error_message = $1, human_input = '{}'::jsonb
	FROM abandoned a
	WHERE (g.org_id, g.incident_id, g.operation_id) = (a.org_id, a.incident_id, a.operation_id)`, failedPostmortemGeneration)
	return err
}

func postmortemGenerationFailure(err error) string {
	for _, failure := range []error{
		authz.ErrNotAMember, postmortem.ErrUnknown, postmortem.ErrNotEligible,
		postmortem.ErrAlreadyExists, postmortem.ErrDraftGeneration, postmortem.ErrGenerationUnavailable,
		postmortem.ErrSnapshotTooLarge, postmortem.ErrLegacyDocument, postmortem.ErrRevisionChanged,
		postmortem.ErrSourceChanged, postmortem.ErrUnavailableEvidence,
	} {
		if errors.Is(err, failure) {
			return failure.Error()
		}
	}
	return ""
}
