package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/api/listing"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/project"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) Projects(ctx context.Context, who authz.Principal, org uuid.UUID, limit int, cursor string) ([]project.Project, string, error) {
	if who.Organization() != org || !who.HavePermission(authz.ConversationRead) {
		return nil, "", ErrNotAMember
	}
	scope := "projects/" + org.String() + "/" + who.UserID().String()
	at, id, err := decodeCursor(cursor, scope)
	if err != nil {
		return nil, "", listing.ErrBadCursor
	}
	limit = pageLimit(limit)
	params := dbgen.ListProjectsParams{
		OrgID:    org,
		UserID:   who.UserID(),
		Admin:    who.Role() == authz.Admin,
		PageSize: int32(limit + 1),
	}
	if at != nil {
		params.AfterTime = pgtype.Timestamptz{Time: *at, Valid: true}
		params.AfterID = pgtype.UUID{Bytes: *id, Valid: true}
	}
	rows, err := p.queries.ListProjects(ctx, params)
	if err != nil {
		return nil, "", err
	}
	var next string
	if len(rows) > limit {
		last := rows[limit-1]
		next = encodeCursor(scope, last.CreatedAt.Time, last.ProjectID)
		rows = rows[:limit]
	}
	items := make([]project.Project, 0, len(rows))
	for _, row := range rows {
		items = append(items, projectFromRow(who, row))
	}
	return items, next, nil
}

func projectFromRow(who authz.Principal, row dbgen.ListProjectsRow) project.Project {
	return project.Project{
		ID:          row.ProjectID,
		Name:        row.Name,
		Description: row.Description,
		CanManage:   who.HavePermission(authz.ConversationWrite) && (row.Owned || who.Role() == authz.Admin),
	}
}

func (p *Database) Project(ctx context.Context, who authz.Principal, org uuid.UUID, id uuid.UUID) (project.Project, error) {
	return readProject(ctx, p.queries, who, org, id)
}

func readProject(ctx context.Context, queries *dbgen.Queries, who authz.Principal, org uuid.UUID, id uuid.UUID) (project.Project, error) {
	if who.Organization() != org || !who.HavePermission(authz.ConversationRead) {
		return project.Project{}, ErrNotAMember
	}
	row, err := queries.ReadProject(ctx, dbgen.ReadProjectParams{
		OrgID:     org,
		ProjectID: id,
		UserID:    who.UserID(),
		Admin:     who.Role() == authz.Admin,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return project.Project{}, project.ErrUnknown
	}
	if err != nil {
		return project.Project{}, err
	}
	result := projectFromRow(who, dbgen.ListProjectsRow{
		ProjectID:   row.ProjectID,
		Name:        row.Name,
		Description: row.Description,
		Owned:       row.Owned,
	})
	result.Instructions = row.Instructions
	return result, nil
}

// Serialize Project access changes with Organization member removal and role changes.
func lockProjectWriter(ctx context.Context, queries *dbgen.Queries, who authz.Principal, org uuid.UUID) error {
	if who.Organization() != org || !who.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	if _, err := queries.LockOrganizationForMembershipChange(ctx, org); err != nil {
		return err
	}
	role, err := queries.LockAgentToolMembership(ctx, dbgen.LockAgentToolMembershipParams{OrgID: org, UserID: who.UserID()})
	if errors.Is(err, pgx.ErrNoRows) || err == nil && role != string(who.Role()) {
		return authz.ErrNotAMember
	}
	return err
}

func (p *Database) changeProject(ctx context.Context, who authz.Principal, org uuid.UUID, id uuid.UUID, action audit.Action, change func(*dbgen.Queries) error) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if err := lockProjectWriter(ctx, queries, who, org); err != nil {
			return err
		}
		if action != audit.ActionProjectCreated {
			current, err := readProject(ctx, queries, who, org, id)
			if err != nil {
				return err
			}
			if !current.CanManage {
				return project.ErrUnknown
			}
		}
		if err := change(queries); err != nil {
			return err
		}
		// Organization audit readers need not be Project members.
		return recordMutationAudit(ctx, queries, who, action, audit.Target{Kind: audit.TargetProject}, nil)
	})
}

func (p *Database) CreateProject(ctx context.Context, who authz.Principal, org uuid.UUID, value project.Project) error {
	return p.changeProject(ctx, who, org, value.ID, audit.ActionProjectCreated, func(q *dbgen.Queries) error {
		return q.CreateProject(ctx, dbgen.CreateProjectParams{
			OrgID:        org,
			ProjectID:    value.ID,
			OwnerID:      who.UserID(),
			Name:         value.Name,
			Description:  value.Description,
			Instructions: value.Instructions,
		})
	})
}

func (p *Database) UpdateProject(ctx context.Context, who authz.Principal, org uuid.UUID, id uuid.UUID, changes project.Changes) error {
	return p.changeProject(ctx, who, org, id, audit.ActionProjectUpdated, func(q *dbgen.Queries) error {
		params := dbgen.UpdateProjectParams{OrgID: org, ProjectID: id}
		if changes.Name != nil {
			params.Name = pgtype.Text{String: *changes.Name, Valid: true}
		}
		if changes.Instructions != nil {
			params.Instructions = pgtype.Text{String: *changes.Instructions, Valid: true}
		}
		if changes.Description != nil {
			params.Description = pgtype.Text{String: *changes.Description, Valid: true}
		}
		return q.UpdateProject(ctx, params)
	})
}

func (p *Database) DeleteProject(ctx context.Context, who authz.Principal, org uuid.UUID, id uuid.UUID) error {
	return p.changeProject(ctx, who, org, id, audit.ActionProjectDeleted, func(q *dbgen.Queries) error {
		return q.DeleteProject(ctx, dbgen.DeleteProjectParams{OrgID: org, ProjectID: id})
	})
}

func (p *Database) ProjectMembers(ctx context.Context, who authz.Principal, org uuid.UUID, id uuid.UUID, eligible bool, search string, limit int, cursor string) ([]project.Member, string, error) {
	current, err := p.Project(ctx, who, org, id)
	if err != nil {
		return nil, "", err
	}
	if eligible && !current.CanManage {
		return nil, "", project.ErrUnknown
	}
	scope := fmt.Sprintf("members/%s/%s/%s/%t", org, who.UserID(), id, eligible)
	at, after, err := decodeCursor(cursor, scope)
	if err != nil {
		return nil, "", listing.ErrBadCursor
	}
	limit = pageLimit(limit)
	params := dbgen.ProjectMembersParams{
		OrgID:     org,
		ProjectID: id,
		Eligible:  eligible,
		Search:    search,
		PageSize:  int32(limit + 1),
	}
	if at != nil {
		params.AfterTime = pgtype.Timestamptz{Time: *at, Valid: true}
		params.AfterID = pgtype.UUID{Bytes: *after, Valid: true}
	}
	rows, err := p.queries.ProjectMembers(ctx, params)
	if err != nil {
		return nil, "", err
	}
	var next string
	if len(rows) > limit {
		last := rows[limit-1]
		next = encodeCursor(scope, last.CreatedAt, last.UserID)
		rows = rows[:limit]
	}
	items := make([]project.Member, 0, len(rows))
	for _, row := range rows {
		items = append(items, project.Member{UserID: row.UserID, DisplayName: row.DisplayName, Owner: row.Owner})
	}
	return items, next, nil
}

func (p *Database) SetProjectMember(ctx context.Context, who authz.Principal, org uuid.UUID, id, user uuid.UUID, add bool) error {
	action := audit.ActionProjectMemberRemoved
	if add {
		action = audit.ActionProjectMemberAdded
	}
	return p.changeProject(ctx, who, org, id, action, func(q *dbgen.Queries) error {

		if !add {
			return q.RemoveProjectMember(ctx, dbgen.RemoveProjectMemberParams{OrgID: org, ProjectID: id, UserID: user})
		}
		if _, err := q.LockAgentToolMembership(ctx, dbgen.LockAgentToolMembershipParams{OrgID: org, UserID: user}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return project.ErrUnknown
			}
			return err
		}
		return q.AddProjectMember(ctx, dbgen.AddProjectMemberParams{OrgID: org, ProjectID: id, UserID: user})
	})
}

func (p *Database) ChatProjectInstructions(ctx context.Context, org uuid.UUID, execution AgentExecution) (string, error) {
	var instructions string
	err := p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		row, err := p.queries.WithTx(tx).ChatProjectInstructions(ctx, dbgen.ChatProjectInstructionsParams{
			OrgID:           org,
			ConversationID:  execution.ConversationID,
			MessageSequence: execution.MessageSequence,
			UserRole:        int16(conversation.RoleUser),
			AdminRole:       string(authz.Admin),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		role, known := authz.ParseRole(row.Role)
		if known && role.Grants(authz.ConversationWrite) {
			instructions = row.Instructions
		}
		return nil
	})
	return instructions, err
}
