package app

import (
	"fmt"
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/open-cluster/oc-control-plane/internal/agent"
	"github.com/open-cluster/oc-control-plane/internal/api"
	"github.com/open-cluster/oc-control-plane/internal/auth/identity"
	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/correlation"
	"github.com/open-cluster/oc-control-plane/internal/health"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/alertmanager"
	"github.com/open-cluster/oc-control-plane/internal/integrations/genericwebhook"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres"
	"github.com/open-cluster/oc-control-plane/internal/telemetry"
	"github.com/open-cluster/oc-control-plane/internal/webhooks"
)

func httpRoutes(process assembled) (http.Handler, error) {
	healthRouter := health.Handlers{
		Ready:   process.database.Ping,
		Metrics: process.telemetry.MetricsHandler,
		Logger:  process.logger,
	}.Router()

	mux := http.NewServeMux()
	mux.Handle("/healthz", healthRouter)
	mux.Handle("/readyz", healthRouter)
	mux.Handle("/metrics", healthRouter)

	mux.Handle("/webhooks/", webhookSurface(process))
	apiRoutes, err := apiRouter(process)
	if err != nil {
		return nil, err
	}
	mux.Handle("/api/", apiRoutes)
	return mux, nil
}

func webhookSurface(process assembled) http.Handler {
	logged := observability.HTTPRequestLogger(process.logger, webhookRouter(process))
	return correlation.Middleware(otelhttp.NewHandler(logged, "webhooks"))
}

func apiRouter(process assembled) (http.Handler, error) {
	cfg := process.config
	if bearing := process.catalog.CredentialBearing(); len(bearing) > 0 &&
		!process.sealer.Configured() {
		return nil, fmt.Errorf("%s is required: the catalog serves %s, which take a "+
			"credential, and this deployment has no key to seal one under",
			config.EnvSealingKeyFile, strings.Join(bearing, ", "))
	}

	identities := identity.Handlers{
		Database:         process.database,
		Logger:           process.logger,
		OIDC:             identity.NewOIDC(),
		OIDCIssuer:       cfg.OIDCIssuer,
		OIDCClientID:     cfg.OIDCClientID,
		OIDCClientSecret: cfg.OIDCClientSecret,
		PublicURL:        cfg.PublicURL,
	}
	protected, err := api.Handlers{
		Database:                 process.database,
		Logger:                   process.logger,
		Identity:                 identities,
		Origin:                   cfg.PublicURL,
		Catalog:                  process.catalog,
		WebhookTypes:             webhookTypes(webhookAdapters()),
		Sealer:                   process.sealer,
		AgentAvailable:           process.prepareExecution != nil,
		PostmortemDraft:          agent.PostmortemDraft(process.chatModel, cfg.ModelAPIKey),
		StreamContext:            process.streamContext,
		InvestigationWindowLead:  defaultInvestigationWindowLead,
		MaxPendingInvestigations: cfg.MaxPendingInvestigations,
		PublicURL:                cfg.PublicURL,
	}.Router()
	if err != nil {
		return nil, fmt.Errorf("assembling the API surface: %w", err)
	}
	authentication := identities.Authentication()
	mux := http.NewServeMux()
	mux.Handle("POST "+identity.Base+"/auth/local/bootstrap", authentication.LocalBootstrap)
	mux.Handle("POST "+identity.Base+"/auth/local/sign-in", authentication.LocalSignIn)
	mux.Handle("GET "+identity.Base+"/auth/oidc/start", authentication.OIDCStart)
	mux.Handle("GET "+identity.Base+"/auth/oidc/callback", authentication.OIDCCallback)
	mux.Handle("DELETE "+identity.Base+"/session", authentication.SignOut)
	mux.Handle("/api/", protected)
	return correlation.Middleware(mux), nil
}

func webhookRouter(process assembled) http.Handler {
	cfg := process.config
	agentAvailable := process.prepareExecution != nil
	slackAgent := &webhooks.SlackAgent{
		SigningSecret:  cfg.SlackSigningSecret,
		AgentAvailable: agentAvailable,
		WakeExecution:  process.executionWake,
	}
	if cfg.SlackInteractivity {
		slackAgent.InteractionClient = process.slackClient
		slackAgent.Sealer = process.sealer
	}
	return webhooks.Handlers{
		Database: process.database,
		Logger:   process.logger,
		Adapters: webhookAdapters(),
		Slack:    slackAgent,
		AlertAdmission: storage.AlertAdmissionPolicy{
			AgentAvailable: agentAvailable,
			WindowLead:     defaultInvestigationWindowLead,
			MaximumPending: cfg.MaxPendingInvestigations,
		},
	}.Router()
}

func webhookAdapters() webhooks.Adapters {
	return webhooks.Adapters{
		"alertmanager":    alertmanager.Adapter{},
		"generic_webhook": genericwebhook.Adapter{},
	}
}

func webhookTypes(adapters webhooks.Adapters) map[integrations.Provider]bool {
	types := make(map[integrations.Provider]bool, len(adapters))
	for provider := range adapters {
		types[provider] = true
	}
	return types
}
