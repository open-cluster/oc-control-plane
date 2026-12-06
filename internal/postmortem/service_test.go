package postmortem

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
)

type serviceStore struct {
	input      GenerationInput
	contextErr error
	current    Postmortem
	created    Postmortem
	replaced   Postmortem
}

func (s *serviceStore) GenerationInput(context.Context, uuid.UUID,
	uuid.UUID) (GenerationInput, error) {
	return s.input, s.contextErr
}
func (s *serviceStore) Postmortem(context.Context, uuid.UUID,
	uuid.UUID) (Postmortem, error) {
	if s.current.IncidentID == uuid.Nil {
		return Postmortem{}, ErrUnknown
	}
	return s.current, nil
}
func (s *serviceStore) CreateDraft(_ context.Context, _ authz.Principal,
	_ uuid.UUID, draft Postmortem, _ []uuid.UUID) (Postmortem, error) {
	s.created = draft
	return draft, nil
}
func (s *serviceStore) ReplaceDraft(_ context.Context, _ authz.Principal,
	_ uuid.UUID, _ Status, draft Postmortem, _ []uuid.UUID) (Postmortem, error) {
	s.replaced = draft
	return draft, nil
}
func (s *serviceStore) Correct(context.Context, authz.Principal, uuid.UUID,
	uuid.UUID, Corrections) (Postmortem, error) {
	return Postmortem{}, nil
}
func (s *serviceStore) Review(context.Context, authz.Principal, uuid.UUID,
	uuid.UUID) (Postmortem, error) {
	return Postmortem{}, nil
}

func TestServiceGeneratesOnlyForResolvedIncidentsAndRevisionsRegeneration(t *testing.T) {
	t.Parallel()

	organization := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	incidentID := uuid.New()
	store := &serviceStore{contextErr: ErrNotEligible}
	service := Service{
		Store: store,
		Draft: func(_ context.Context, input GenerationInput, _ string) (Postmortem, error) {
			return Postmortem{IncidentID: input.IncidentID, Title: input.Title, Status: StatusDraft, Revision: 1}, nil
		},
	}
	if _, err := service.Generate(context.Background(), authz.Principal{}, organization,
		incidentID, HumanInput{}); !errors.Is(err, ErrNotEligible) {
		t.Fatalf("unresolved generation error = %v", err)
	}
	if store.created.IncidentID != uuid.Nil {
		t.Fatal("an unresolved incident created a postmortem")
	}

	store.contextErr = nil
	store.input = GenerationInput{IncidentID: incidentID, Title: "Checkout unavailable"}
	created, err := service.Generate(context.Background(), authz.Principal{}, organization,
		incidentID, HumanInput{})
	if err != nil || created.Revision != 1 || store.created.IncidentID != incidentID {
		t.Fatalf("created=%+v stored=%+v err=%v", created, store.created, err)
	}

	impact := "Operator-confirmed checkout impact."
	store.current = ApplyCorrections(created, Corrections{Impact: &impact})
	replaced, err := service.Regenerate(context.Background(), authz.Principal{},
		organization, incidentID, HumanInput{Resolution: "Rolled back the deployment."})
	if err != nil || replaced.Revision != 2 || replaced.Status != StatusDraft ||
		store.replaced.Resolution != "Rolled back the deployment." ||
		store.replaced.Impact != impact {
		t.Fatalf("replaced=%+v stored=%+v err=%v", replaced, store.replaced, err)
	}
}

func TestPostmortemManualFieldProvenanceIsPrivateAndSurvivesRegeneration(t *testing.T) {
	impact := "Operator-confirmed impact."
	summary := "Reviewed timeline of the event."
	current := ApplyCorrections(Postmortem{
		manualFields:     make(map[string]bool),
		IncidentID:       uuid.New(),
		Impact:           NeedsHumanInput,
		ExecutiveSummary: NeedsHumanInput,
	}, Corrections{Impact: &impact, ExecutiveSummary: &summary})
	stored, err := MarshalStored(current)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(stored, []byte("_manualFields")) {
		t.Fatal("stored document omitted editor provenance")
	}
	var restored Postmortem
	if err := json.Unmarshal(stored, &restored); err != nil {
		t.Fatal(err)
	}
	published, err := json.Marshal(restored)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(published, []byte("_manualFields")) {
		t.Fatal("private editor provenance leaked to public JSON")
	}
	generated := Postmortem{
		IncidentID:       current.IncidentID,
		Impact:           "New unverified impact.",
		ExecutiveSummary: "New unverified summary.",
	}
	generated.manualFields = make(map[string]bool)
	regenerated := ApplyCorrections(generated, restored.operatorCorrections())
	if regenerated.Impact != impact || regenerated.ExecutiveSummary != summary {
		t.Fatalf("regeneration lost operator corrections: %+v", regenerated)
	}
}

func TestLegacyPostmortemCannotRegenerateWithoutOwnership(t *testing.T) {
	t.Parallel()

	incident := uuid.New()
	store := &serviceStore{current: Postmortem{
		IncidentID: incident,
		Revision:   3,
		Status:     StatusReviewed,
		Impact:     "Operator recorded a seven-minute outage.",
	}}
	service := Service{
		Store: store,
		Draft: func(context.Context, GenerationInput, string) (Postmortem, error) {
			t.Error("legacy Postmortem reached the model without verified field ownership")
			return Postmortem{}, nil
		},
	}
	_, err := service.Regenerate(t.Context(), authz.Principal{}, uuid.New(), incident, HumanInput{})
	if !errors.Is(err, ErrLegacyDocument) || store.replaced.IncidentID != uuid.Nil {
		t.Fatalf("legacy regeneration replaced the retained document: %+v, %v", store.replaced, err)
	}
}
