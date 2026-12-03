package postmortem

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

type Corrections struct {
	Title               *string           `json:"title,omitempty"`
	ExecutiveSummary    *string           `json:"executiveSummary,omitempty"`
	Impact              *string           `json:"impact,omitempty"`
	Detection           *string           `json:"detection,omitempty"`
	Timeline            *[]TimelineEntry  `json:"timeline,omitempty"`
	RootCauses          *[]CitedStatement `json:"rootCauses,omitempty"`
	ContributingFactors *[]CitedStatement `json:"contributingFactors,omitempty"`
	Resolution          *string           `json:"resolution,omitempty"`
	WhatWentWell        *[]string         `json:"whatWentWell,omitempty"`
	WhatWentWrong       *[]string         `json:"whatWentWrong,omitempty"`
	DetectionGaps       *[]string         `json:"detectionGaps,omitempty"`
	ActionItems         *[]ActionItem     `json:"actionItems,omitempty"`
	OpenQuestions       *[]string         `json:"openQuestions,omitempty"`
}

type Store interface {
	GenerationInput(ctx context.Context, org uuid.UUID,
		incident uuid.UUID) (GenerationInput, error)
	Postmortem(ctx context.Context, org uuid.UUID,
		incident uuid.UUID) (Postmortem, error)
	CreateDraft(ctx context.Context, who authz.Principal, org uuid.UUID,
		draft Postmortem, sourceIDs []uuid.UUID) (Postmortem, error)
	ReplaceDraft(ctx context.Context, who authz.Principal, org uuid.UUID,
		currentStatus Status, draft Postmortem, sourceIDs []uuid.UUID) (Postmortem, error)
	Correct(ctx context.Context, who authz.Principal, org uuid.UUID,
		incident uuid.UUID, corrections Corrections) (Postmortem, error)
	Review(ctx context.Context, who authz.Principal, org uuid.UUID,
		incident uuid.UUID) (Postmortem, error)
}

// testimonySources identifies the Conversations whose testimony entered a draft.
func testimonySources(input GenerationInput) []uuid.UUID {
	seen := make(map[uuid.UUID]bool)
	var sources []uuid.UUID
	for _, message := range input.Messages {
		if message.ConversationID == uuid.Nil || seen[message.ConversationID] {
			continue
		}
		seen[message.ConversationID] = true
		sources = append(sources, message.ConversationID)
	}
	return sources
}

// DraftGenerator produces a Postmortem from an authorized Incident snapshot.
type DraftGenerator func(context.Context, GenerationInput, string) (Postmortem, error)

type Service struct {
	Store Store
	Draft DraftGenerator
}

func (s Service) generateDraft(ctx context.Context, input GenerationInput, author string) (Postmortem, error) {
	if s.Draft != nil {
		return s.Draft(ctx, input, author)
	}
	return DraftFrom(input), nil
}

func (s Service) Generate(
	ctx context.Context,
	who authz.Principal,
	organization uuid.UUID,
	incident uuid.UUID,
	human HumanInput,
) (Postmortem, error) {
	input, err := s.Store.GenerationInput(ctx, organization, incident)
	if err != nil {
		return Postmortem{}, err
	}
	if s.Draft != nil {
		_, err := s.Store.Postmortem(ctx, organization, incident)
		switch {
		case err == nil:
			return Postmortem{}, ErrAlreadyExists
		case !errors.Is(err, ErrUnknown):
			return Postmortem{}, err
		}
	}
	input.IncidentID = incident
	input.Human = human
	draft, err := s.generateDraft(ctx, input, who.DisplayName())
	if err != nil {
		return Postmortem{}, err
	}
	draft = MarkHumanInput(draft, human)
	return s.Store.CreateDraft(ctx, who, organization, draft, testimonySources(input))
}

func (s Service) Regenerate(
	ctx context.Context,
	who authz.Principal,
	organization uuid.UUID,
	incident uuid.UUID,
	human HumanInput,
) (Postmortem, error) {
	current, err := s.Store.Postmortem(ctx, organization, incident)
	if err != nil {
		return Postmortem{}, err
	}
	if current.manualFields == nil {
		return Postmortem{}, ErrLegacyDocument
	}
	input, err := s.Store.GenerationInput(ctx, organization, incident)
	if err != nil {
		return Postmortem{}, err
	}
	input.IncidentID = incident
	input.Human = human
	input.OperatorCorrections = current.operatorCorrections()
	draft, err := s.generateDraft(ctx, input, who.DisplayName())
	if err != nil {
		return Postmortem{}, err
	}
	draft.manualFields = current.manualFields
	draft = ApplyCorrections(draft, input.OperatorCorrections)
	draft = MarkHumanInput(draft, human)
	draft.Revision = current.Revision + 1
	return s.Store.ReplaceDraft(ctx, who, organization, current.Status, draft, testimonySources(input))
}
