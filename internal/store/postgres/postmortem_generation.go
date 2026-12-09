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
)

const PostmortemGenerationQueue = "postmortem_generation"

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
		if err := authorizeAgentActor(ctx, p.queries.WithTx(tx), org, authz.PostmortemWrite, actor.UserID().String()); err != nil {
			return err
		}
		var eligible bool
		err := tx.QueryRow(ctx, `SELECT status = $3 AND resolved_at IS NOT NULL
			FROM incident WHERE org_id = $1 AND incident_id = $2 FOR UPDATE`,
			org, incidentID, int16(incident.StatusResolved)).Scan(&eligible)
		if errors.Is(err, pgx.ErrNoRows) {
			return postmortem.ErrUnknown
		}
		if err != nil {
			return err
		}

		var user uuid.UUID
		var savedDigest []byte
		err = tx.QueryRow(ctx, `SELECT user_id, input_digest FROM postmortem_generation
			WHERE org_id = $1 AND incident_id = $2 AND operation_id = $3`, org, incidentID, id).Scan(&user, &savedDigest)
		if err == nil {
			if user != actor.UserID() || !bytes.Equal(savedDigest, digest[:]) {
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

		current, err := readWebPostmortem(ctx, tx, org, incidentID, false)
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
		_, err = tx.Exec(ctx, `INSERT INTO postmortem_generation (
			org_id, incident_id, operation_id, user_id, session_id, source_address, request_id,
			expected_revision, expected_status, human_input, input_digest, job_id
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
			org, incidentID, id, actor.UserID(), actor.SessionID(), actor.SourceAddress(), actor.RequestID(),
			current.Revision, string(current.Status), input, digest[:], job.Job.ID)
		if err == nil {
			operation = postmortem.Generation{OperationID: id, Status: "queued"}
		}
		return err
	})
	return operation, err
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
		operation.Error = "postmortem generation could not be completed"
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
		if err := tx.QueryRow(ctx, `SELECT expected_revision, expected_status, human_input
			FROM postmortem_generation WHERE org_id = $1 AND incident_id = $2 AND operation_id = $3
			  AND job_id = $4 AND outcome = ''`, args.OrgID, args.IncidentID, args.OperationID, job.ID).
			Scan(&store.expectedRevision, &store.expectedStatus, &input); err != nil {
			return err
		}
		var err error
		actor, err = store.generationActor(ctx, tx)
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
		actor, err := s.generationActor(ctx, tx)
		if err != nil {
			return err
		}
		result, err = save(tx, actor)
		if err != nil {
			return err
		}
		return s.complete(ctx, tx, "completed", result.Revision, "")
	})
	return result, err
}

func (s postmortemGenerationStore) generationActor(ctx context.Context, tx pgx.Tx) (authz.Principal, error) {
	args := s.job.Args
	var user, session uuid.UUID
	var address, request, name, email, role string
	err := tx.QueryRow(ctx, `SELECT g.user_id, g.session_id, g.source_address, g.request_id,
		u.display_name, u.email, membership.role
	FROM postmortem_generation g
	JOIN organization_membership membership ON membership.org_id = g.org_id AND membership.user_id = g.user_id
	JOIN app_user u ON u.user_id = g.user_id AND u.disabled_at IS NULL
	WHERE g.org_id = $1 AND g.incident_id = $2 AND g.operation_id = $3
	FOR SHARE OF membership, u`, args.OrgID, args.IncidentID, args.OperationID).
		Scan(&user, &session, &address, &request, &name, &email, &role)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !authz.Role(role).Grants(authz.PostmortemWrite) {
		return authz.Principal{}, authz.ErrNotAMember
	}
	if err != nil {
		return authz.Principal{}, err
	}
	actor, err := authz.NewPrincipal(user, session, name, email, authz.Membership{Organization: args.OrgID, Role: authz.Role(role)})
	return actor.WithRequest(address, request), err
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
	result, err := tx.Exec(ctx, `UPDATE postmortem_generation
		SET outcome = $5, revision = $6, error_message = $7, human_input = '{}'::jsonb
		WHERE org_id = $1 AND incident_id = $2 AND operation_id = $3 AND job_id = $4 AND outcome = ''`,
		args.OrgID, args.IncidentID, args.OperationID, s.job.ID, status, revision, note)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return postmortem.ErrGenerationConflict
	}
	_, err = river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, s.job)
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
