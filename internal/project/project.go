package project

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

var ErrUnknown = errors.New("project not found")

type Project struct {
	Instructions string    `json:"instructions,omitempty"`
	ID           uuid.UUID `json:"id"`
	Name         string    `json:"name"`
	Description  string    `json:"description"`
	CanManage    bool      `json:"canManage"`
}

type Changes struct {
	Instructions *string `json:"instructions"`
	Name         *string `json:"name"`
	Description  *string `json:"description"`
}

type Member struct {
	UserID      uuid.UUID `json:"userId"`
	DisplayName string    `json:"displayName"`
	Owner       bool      `json:"owner,omitempty"`
}

type Store interface {
	Projects(context.Context, authz.Principal, uuid.UUID, int, string) ([]Project, string, error)
	Project(context.Context, authz.Principal, uuid.UUID, uuid.UUID) (Project, error)
	CreateProject(context.Context, authz.Principal, uuid.UUID, Project) error
	UpdateProject(context.Context, authz.Principal, uuid.UUID, uuid.UUID, Changes) error
	DeleteProject(context.Context, authz.Principal, uuid.UUID, uuid.UUID) error
	ProjectMembers(context.Context, authz.Principal, uuid.UUID, uuid.UUID, bool, string, int, string) ([]Member, string, error)
	SetProjectMember(context.Context, authz.Principal, uuid.UUID, uuid.UUID, uuid.UUID, bool) error
}
