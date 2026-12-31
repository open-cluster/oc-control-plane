package controlplane

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
)

func TestIntegrationListingAppliesDocumentedCapabilities(t *testing.T) {
	plane := startIntegrationPlane(t)
	base := plane.base(surfaceOrg)
	alpha := plane.createAlertmanager(t, "Alpha receiver")
	zulu := plane.createAlertmanager(t, "Zulu receiver")

	status, body := plane.call(t, http.MethodPost, base+"/integrations", map[string]any{
		"type": "kubernetes", "name": "Cluster runtime",
		"relayId": plane.relay.registration.String(),
	})
	if status != http.StatusCreated {
		t.Fatalf("creating relay integration = %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodDelete,
		base+"/integrations/"+zulu.Integration.ID, nil)
	if status != http.StatusNoContent {
		t.Fatalf("disabling integration = %d: %s", status, body)
	}

	list := func(query string) []integrationBody {
		t.Helper()
		status, body := plane.call(t, http.MethodGet, base+"/integrations"+query, nil)
		if status != http.StatusOK {
			t.Fatalf("listing %s = %d: %s", query, status, body)
		}
		var page struct {
			Items []integrationBody `json:"items"`
		}
		decodeInto(t, body, &page)
		return page.Items
	}

	if items := list("?search=Alpha"); len(items) != 1 || items[0].ID != alpha.Integration.ID {
		t.Errorf("search returned %+v", items)
	}
	typed := list("?type=kubernetes")
	if len(typed) != 1 || typed[0].Type != "kubernetes" {
		t.Errorf("type filter returned %+v", typed)
	}
	bound := list("?relay=" + plane.relay.registration.String())
	if len(bound) != 1 || bound[0].RelayID != plane.relay.registration.String() {
		t.Errorf("relay filter returned %+v", bound)
	}
	for _, integration := range list("") {
		if integration.ID == zulu.Integration.ID {
			t.Fatal("disconnected integration remained installed")
		}
	}

	ascending := list("?sort=createdAt")
	descending := list("?sort=-createdAt")
	if len(ascending) < 2 || len(ascending) != len(descending) ||
		ascending[0].ID != descending[len(descending)-1].ID {
		t.Errorf("ascending=%v descending=%v", integrationIDs(ascending), integrationIDs(descending))
	}
}

func TestIncidentListingAppliesDocumentedCapabilities(t *testing.T) {
	plane := startIncidents(t)
	began := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	alphaKey := "group-alpha-token"
	zuluKey := "group-zulu-token"
	for _, payload := range []string{
		grouped(alphaKey, "alpha-1", "AlphaFailure", began),
		grouped(alphaKey, "alpha-2", "AlphaFailure", began.Add(time.Minute)),
		grouped(zuluKey, "zulu-1", "ZuluFailure", began.Add(2*time.Minute)),
		groupedResolution(zuluKey, "zulu-1", "ZuluFailure",
			began.Add(2*time.Minute), began.Add(3*time.Minute)),
	} {
		if status := plane.deliver(t, payload); status != http.StatusAccepted {
			t.Fatalf("seeding incident = %d", status)
		}
	}

	if items := plane.incidents(t, "?search=ALPHA").Items; len(items) != 1 || items[0].Title != "AlphaFailure" {
		t.Errorf("title search returned %+v", items)
	}
	if items := plane.incidents(t, "?search=group-zulu-token").Items; len(items) != 1 || items[0].Grouping.Key != zuluKey {
		t.Errorf("grouping-key search returned %+v", items)
	}
	if items := plane.incidents(t, "?status=resolved").Items; len(items) != 1 || items[0].Status != "resolved" {
		t.Errorf("status filter returned %+v", items)
	}
	if items := plane.incidents(t, "?integrationId="+uuid.NewString()).Items; len(items) != 0 {
		t.Errorf("integration filter returned %+v", items)
	}

	for _, field := range []string{"lastSeenAt", "firstSeenAt", "title", "alertEventCount"} {
		ascending := plane.incidents(t, "?sort="+field).Items
		descending := plane.incidents(t, "?sort=-"+field).Items
		if len(ascending) != 2 || len(descending) != 2 || ascending[0].ID != descending[1].ID {
			t.Errorf("sort %s did not reverse the rows", field)
		}
	}
}

func TestIncidentSearchTreatsPunctuationLiterally(t *testing.T) {
	plane := startIncidents(t)
	began := time.Now().UTC().Add(-time.Hour)
	for _, payload := range []string{
		grouped(`group%api\v1`, "one", "checkout_api", began),
		grouped("group-api-v1", "two", "checkout-api", began),
	} {
		if status := plane.deliver(t, payload); status != http.StatusAccepted {
			t.Fatalf("seeding incident = %d", status)
		}
	}
	for _, term := range []string{"CHECKOUT_API", "group%api", `api\v1`} {
		items := plane.incidents(t, "?search="+url.QueryEscape(term)).Items
		if len(items) != 1 || items[0].Title != "checkout_api" {
			t.Errorf("literal search %q returned %+v", term, items)
		}
	}
}

func TestInvestigationFiltersPrecedePagination(t *testing.T) {
	plane := startIntegrationPlaneWithOptions(t, app.Options{Model: &blockingModel{}})
	first := plane.openIncident(t, "Checkout", "checkout")
	second := plane.openIncident(t, "Payments", "payments")
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(t.Context()) })
	high, low := uuid.NewString(), uuid.NewString()
	if low > high {
		low, high = high, low
	}
	_, err = conn.Exec(t.Context(), `
		INSERT INTO investigation (org_id, investigation_id, incident_id, subject, window_from, window_until, status, concluded_at)
		VALUES ($1, $2, $4, 'Checkout_api%\v1 first', now(), now(), 1, NULL),
		       ($1, $3, $4, 'Checkout_api%\v1 second', now(), now(), 1, NULL),
		       ($1, gen_random_uuid(), $4, 'Checkout-api%\v1', now(), now(), 1, NULL),
		       ($1, gen_random_uuid(), $4, 'Checkout_apiX\v1', now(), now(), 1, NULL),
		       ($1, gen_random_uuid(), $4, 'Checkout_api%v1', now(), now(), 1, NULL),
		       ($1, gen_random_uuid(), $5, 'Checkout_api%\v1', now(), now(), 1, NULL),
		       ($1, gen_random_uuid(), $4, 'Checkout_api%\v1', now(), now(), 2, now())`,
		surfaceOrg, high, low, first, second)
	if err != nil {
		t.Fatal(err)
	}
	path := plane.base(surfaceOrg) + "/investigations?"
	filter := "incidentId=" + first + "&search=" + url.QueryEscape(`  CHECKOUT_API%\V1  `) + "&status=queued&limit=1"
	var cursor string
	for _, want := range []string{high, low} {
		status, body := plane.call(t, http.MethodGet, path+filter+cursor, nil)
		var page struct {
			Items []struct{ ID, Status string }
			Next  *string
		}
		decodeInto(t, body, &page)
		if status != http.StatusOK || len(page.Items) != 1 || page.Items[0].ID != want || page.Items[0].Status != "queued" ||
			(page.Next != nil) != (want == high) {
			t.Fatalf("page for %s with %s returned %d %s", want, filter+cursor, status, body)
		}
		if page.Next != nil {
			cursor = "&cursor=" + url.QueryEscape(*page.Next)
		}
	}
	for _, query := range []string{"search=missing", "search=checkout&status=cancelled", "search=" + strings.Repeat("é", 128)} {
		status, body := plane.call(t, http.MethodGet, path+query, nil)
		if status != http.StatusOK || !strings.Contains(body, `"items":[]`) {
			t.Errorf("empty result for %q = %d %s", query, status, body)
		}
	}
	for _, query := range []string{"status=completed", "status=", "status=queued&status=queued", "search=++",
		"search=x&search=y", "search=" + strings.Repeat("é", 129), "cursor=bad", "incidentId=bad"} {
		if status, _ := plane.call(t, http.MethodGet, path+query, nil); status != http.StatusBadRequest {
			t.Errorf("invalid query %q = %d", query, status)
		}
	}
	restore := plane.switchOrganization(t, neighbourOrg)
	defer restore()
	if status, body := plane.call(t, http.MethodGet, path+"search=checkout&status=queued", nil); status != http.StatusOK || !strings.Contains(body, `"items":[]`) {
		t.Fatalf("foreign results = %d %s", status, body)
	}
}

func TestConversationAndInvestigationListingsApplyDocumentedCapabilities(t *testing.T) {
	plane := startIntegrationPlaneWithOptions(t, app.Options{Model: &blockingModel{}})
	firstIncident := plane.openIncident(t, "Checkout unavailable", "checkout-unavailable")
	secondIncident := plane.openIncident(t, "Payments unavailable", "payments-unavailable")

	open := func(subject, incidentID string) string {
		t.Helper()
		status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/conversations",
			map[string]any{"title": subject, "incidentId": incidentID})
		if status != http.StatusCreated {
			t.Fatalf("opening conversation = %d: %s", status, body)
		}
		var created struct {
			ID string `json:"id"`
		}
		decodeInto(t, body, &created)
		return created.ID
	}
	firstConversation := open("Checkout follow-up", firstIncident)
	open("Payments follow-up", secondIncident)

	type conversationRow struct {
		ID         string `json:"id"`
		IncidentID string `json:"incidentId"`
		Title      string `json:"title"`
	}
	listConversations := func(query string) []conversationRow {
		t.Helper()
		status, body := plane.call(t, http.MethodGet,
			plane.base(surfaceOrg)+"/conversations"+query, nil)
		if status != http.StatusOK {
			t.Fatalf("listing conversations %s = %d: %s", query, status, body)
		}
		var page struct {
			Items []conversationRow `json:"items"`
		}
		decodeInto(t, body, &page)
		return page.Items
	}

	if rows := listConversations("?search=CHECKOUT"); len(rows) != 1 || rows[0].ID != firstConversation ||
		rows[0].Title != "Checkout follow-up" {
		t.Errorf("conversation search returned %+v", rows)
	}
	if rows := listConversations("?incidentId=" + firstIncident); len(rows) != 1 || rows[0].IncidentID != firstIncident {
		t.Errorf("conversation incident filter returned %+v", rows)
	}
	ascending := listConversations("?sort=lastActivityAt")
	descending := listConversations("?sort=-lastActivityAt")
	if len(ascending) != 2 || len(descending) != 2 || ascending[0].ID != descending[1].ID {
		t.Errorf("conversation sort did not reverse the rows")
	}

	type investigationPage struct {
		Items []struct {
			IncidentID string `json:"incidentId"`
		} `json:"items"`
	}
	status, body := plane.call(t, http.MethodGet,
		plane.base(surfaceOrg)+"/investigations?incidentId="+firstIncident, nil)
	if status != http.StatusOK {
		t.Fatalf("filtering investigations = %d: %s", status, body)
	}
	var investigations investigationPage
	decodeInto(t, body, &investigations)
	for _, field := range []string{`"findings"`, `"hypotheses"`, `"actions"`, `"limitations"`, `"usage"`, `"runs"`} {
		if strings.Contains(body, field+":") {
			t.Errorf("list contains detail-only field %s", field)
		}
	}
	if len(investigations.Items) == 0 {
		t.Fatal("investigation incident filter returned no rows")
	}
	for _, item := range investigations.Items {
		if item.IncidentID != firstIncident {
			t.Errorf("investigation incident filter returned %+v", investigations.Items)
		}
	}
}

func integrationIDs(items []integrationBody) []string {
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ID)
	}
	return ids
}
