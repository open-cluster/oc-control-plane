package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/sirupsen/logrus"

	"github.com/open-cluster/oc-control-plane/internal/agent"
	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/alertmanager"
	"github.com/open-cluster/oc-control-plane/internal/integrations/genericwebhook"
	"github.com/open-cluster/oc-control-plane/internal/integrations/github"
	"github.com/open-cluster/oc-control-plane/internal/integrations/kubernetes"
	"github.com/open-cluster/oc-control-plane/internal/integrations/loki"
	"github.com/open-cluster/oc-control-plane/internal/integrations/prometheus"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	"github.com/open-cluster/oc-control-plane/internal/integrations/tempo"
	"github.com/open-cluster/oc-control-plane/internal/seal"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres"
	"github.com/open-cluster/oc-control-plane/internal/store/s3"
	"github.com/open-cluster/oc-control-plane/internal/telemetry"
)

const (
	ollamaContextSize              = 32_768
	defaultServiceName             = "oc-control-plane"
	defaultShutdownTimeout         = 15 * time.Second
	defaultInventoryInterval       = 5 * time.Minute
	defaultInvestigationWindowLead = conversation.DefaultIncidentWindowLead
)

type Options struct {
	OnListen          func(net.Addr)
	PrepareExecution  agent.PrepareExecution
	Model             model.ChatModel
	ModelBaseURL      string
	InventoryInterval time.Duration
	SlackAPIURL       string
}

func Run(
	ctx context.Context,
	cfg config.Config,
	logOutput io.Writer,
	options Options,
) error {
	telemetry, err := observability.Start(ctx, observability.Options{
		ServiceName:  defaultServiceName,
		OTLPEndpoint: cfg.OTLPEndpoint,
		LogOutput:    logOutput,
		LogLevel:     cfg.LogLevel,
	})
	if err != nil {
		return err
	}
	defer func() {
		if shutdownErr := telemetry.Shutdown(context.WithoutCancel(ctx)); shutdownErr != nil {
			telemetry.Logger.Warn("Telemetry shutdown failed", slog.String("error", "telemetry could not be flushed"))
		}
	}()

	logger := telemetry.Logger
	// AgentScope's default stderr logger can include provider payloads.
	logrus.SetOutput(io.Discard)
	logger.Info("OpenCluster starting",
		slog.String("service", defaultServiceName))

	database, err := storage.OpenDatabase(ctx, cfg.DatabaseDSN)
	if err != nil {
		return err
	}
	defer database.Close()

	if err := database.CheckSchema(ctx); err != nil {
		return fmt.Errorf("checking database schema: %w", err)
	}

	gitHubClient := github.NewClient("")
	var gitHubApp *github.App
	if len(cfg.GitHubAppPrivateKey) > 0 {
		gitHubApp, err = github.NewApp(cfg.GitHubAppID, cfg.GitHubAppPrivateKey, gitHubClient)
		if err != nil {
			return fmt.Errorf("%s: %w", config.EnvGitHubAppKeyFile, err)
		}
	}

	var slackInstaller *slack.Installer
	slackClient := slack.NewClient(options.SlackAPIURL)
	if cfg.SlackClientID != "" {
		slackInstaller, err = slack.NewInstaller(
			cfg.SlackClientID, cfg.SlackClientSecret, options.SlackAPIURL)
		if err != nil {
			return fmt.Errorf("%s: %w", config.EnvSlackClientID, err)
		}
	}

	// integrations catalog ------>
	catalog, err := integrations.NewCatalog(
		alertmanager.Definition(),
		kubernetes.Definition(kubernetes.RelayExecutor{Database: database}),
		slack.Definition(slackClient, slackInstaller),
		github.Definition(gitHubApp, gitHubClient, cfg.GitHubClientID, cfg.GitHubClientSecret),
		genericwebhook.Definition(),
		prometheus.Definition(),
		loki.Definition(),
		tempo.Definition(),
	)
	if err != nil {
		return fmt.Errorf("assembling the integration catalog: %w", err)
	}

	var sealer seal.Sealer
	if len(cfg.SealingKey) > 0 {
		if sealer, err = seal.New(cfg.SealingKey); err != nil {
			return fmt.Errorf("%s: %w", config.EnvSealingKeyFile, err)
		}
	}

	if bearing := catalog.CredentialBearing(); len(bearing) > 0 && !sealer.Configured() {
		return fmt.Errorf("credential encryption key is required for %s; provision or restore the deployment key in the standard mount or through %s",
			strings.Join(bearing, ", "), config.EnvSealingKeyFile)
	}
	if err := database.CheckIntegrationCredentialKey(ctx, sealer); err != nil {
		return fmt.Errorf("checking stored Integration credentials: %w", err)
	}

	var objects *s3.Store
	if cfg.S3Bucket != "" || cfg.S3Endpoint != "" || cfg.S3Region != "" || cfg.S3AccessKey != "" || cfg.S3SecretKey != "" {
		objects, err = s3.New(cfg.S3Endpoint, cfg.S3Region, cfg.S3Bucket, cfg.S3AccessKey, cfg.S3SecretKey)
		if err != nil {
			return err
		}
	}

	prepare := options.PrepareExecution
	chatModel := options.Model
	if prepare == nil && chatModel == nil && cfg.ModelProvider != "" {
		chatModel, err = agent.NewChatModel(ctx, cfg, options.ModelBaseURL, ollamaContextSize)
		if err != nil {
			return err
		}
	}
	if prepare == nil && chatModel != nil {
		interactivity := cfg.SlackInteractivity && slackInstaller != nil && cfg.SlackSigningSecret != "" && sealer.Configured()
		prepare = agent.PrepareAgentExecution(database, catalog, sealer, logger, chatModel, interactivity)
	}

	return serve(ctx, assembled{
		objects:           objects,
		config:            cfg,
		logger:            logger,
		telemetry:         telemetry,
		database:          database,
		catalog:           catalog,
		sealer:            sealer,
		prepareExecution:  prepare,
		chatModel:         chatModel,
		executionWake:     make(chan struct{}, 1),
		live:              &execution.Live{},
		onListen:          options.OnListen,
		inventoryInterval: inventoryInterval(options.InventoryInterval),
		slackClient:       slackClient,
	})
}

func inventoryInterval(replacement time.Duration) time.Duration {
	if replacement > 0 {
		return replacement
	}
	return defaultInventoryInterval
}

type assembled struct {
	objects           *s3.Store
	streamContext     context.Context
	config            config.Config
	logger            *slog.Logger
	telemetry         *observability.Telemetry
	database          *storage.Database
	catalog           integrations.Catalog
	sealer            seal.Sealer
	prepareExecution  agent.PrepareExecution
	chatModel         model.ChatModel
	executionWake     chan struct{}
	live              *execution.Live
	onListen          func(net.Addr)
	inventoryInterval time.Duration
	slackClient       *slack.Client
}
