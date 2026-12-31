<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./docs/logo/dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="./docs/logo/light.svg">
    <img alt="OpenCluster" src="./docs/logo/light.svg" width="344">
  </picture>
</p>

<p align="center">
  <a href="https://docs.open-cluster.io/"><img alt="Documentation" src="https://github.com/open-cluster/oc-control-plane/actions/workflows/docs.yml/badge.svg"></a>
  <a href="./LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/github/license/open-cluster/oc-control-plane"></a>
</p>

<p align="center">
  <a href="https://docs.open-cluster.io/getting-started/quickstart">Quickstart</a> ·
  <a href="https://docs.open-cluster.io/api-reference/overview">API</a> ·
  <a href="https://docs.open-cluster.io/security/overview">Security</a> ·
  <a href="https://docs.open-cluster.io/developers/contributing">Contributing</a> ·
  <a href="https://discord.com/invite/8HrEBhUagE">Discord</a>
</p>

OpenCluster is an open-source AI SRE for operational questions and production incident investigation.

Ask through Slack or the Conversation API using evidence from Kubernetes, GitHub,
metrics, logs, traces, and permitted discussions. Alerts can also start investigations.
OpenCluster reports cited findings, explicit limitations, and recommended next steps.

Every material Finding is backed by the Tool Runs that support it, so operators can inspect
how a conclusion was reached instead of treating the AI response as a black box.
Uncertainty, missing telemetry, and unresolved assumptions remain explicit.
Citations identify the Tool Runs behind findings. Editors and Admins can inspect
available observations from Investigations and web Conversations. Missing or
incomplete evidence is reported explicitly.

> OpenCluster is pre-release software. APIs and storage may change before the first stable release.
> Live model qualification for OSS v0.1 is tracked in [#230](https://github.com/open-cluster/oc-control-plane/issues/230).

## How it works

1. Start a web **Conversation** for an operational question. Its Messages queue individual replies that can use authorized **Tools**.
2. Open an **Investigation** for an evidence-backed report, or use the one started by a firing alert. The report records Findings, Action Proposals, and limitations.
3. Review the report's evidence. Resolved Incidents can produce reviewed **Postmortems**.

Chat retains context across replies. Investigations run independently and produce
reports with Tool Run citations.

## Integrations

OpenCluster currently supports:

- **Kubernetes** — workload state, events, and logs through the OpenCluster Relay
- **GitHub** — repository and change context
- **Slack** — operational context and threaded conversations
- **Prometheus Alertmanager** — alert and Incident intake
- **Generic Webhook** — authenticated JSON alert intake
- **Prometheus** — metric discovery and bounded PromQL queries against approved self-hosted sources
- **Loki** — bounded LogQL log excerpts from approved self-hosted or Grafana Cloud sources
- **Tempo** — trace search and bounded span relationships from approved sources

Integrations expose only the capabilities that were successfully verified for that connection.

The Integration type catalog lists provider identities. Type detail describes configuration fields and connection requirements.
Registered types are available in the running build.

See [Connect your tools](https://docs.open-cluster.io/getting-started/connect-your-tools)
for API setup and provider authorization.

## Capabilities

OpenCluster gathers evidence through read-only Tools and recommends actions for
human review. It does not execute production changes.

## Architecture

OpenCluster is split into a control plane and an optional customer-side Relay.

### Control plane

The control plane receives API requests and webhooks, groups alerts into Incidents,
coordinates Conversations and Investigations, authorizes Tools, and records Tool Runs and
results. The Investigation API exposes structured reports. Slack Chat replies provide progress
and the committed answer in the originating thread.

PostgreSQL is the durable source of truth. Customer-owned state is explicitly scoped to an
Organization, and operational mutations are audited.

Chat and Investigations run on AgentScope, which handles model calls, Tool scheduling,
and context management. PostgreSQL stores checkpoints and fences Tool authorization,
evidence recording, and result acceptance. Slack reply delivery retries are tied to the
Chat execution. Web and Slack admit ordinary questions as Chat.

River uses the same PostgreSQL pool for session cleanup, audit and change retention,
Chat titles, and Postmortem generation. It also clears private input from abandoned
Postmortem generation requests. Audit retention follows each Organization's policy.
Change retention uses a 90-day cutoff. The migration command installs both schemas
before startup.

Chat attachments use PostgreSQL by default. For S3-compatible storage and Compose or Helm credential setup, see
[attachment storage](docs/self-hosting/configuration.mdx#chat-attachments).

After the investigative reply completes, AgentScope makes a separate structured report request.
OpenCluster validates the Conclusion and commits it with the Investigation execution outcome.
Web Chat supports title search, an archive, shared Projects and personal pins for Conversations and Projects. [Organize Conversations](docs/concepts/investigations-and-conversations.mdx).

The API combines Investigation subject search, public status and Incident filters. Incident searches match titles and grouping keys literally. Merged Incidents retain their lifecycle status and Alert Events and record the surviving Incident in `supersededBy`.

Chat commits the assistant Message and Conversation checkpoint together.
The web app requests OpenUI by default. Slack and API clients that omit the presentation header
request plain text. Each Chat execution retains its request format for retries and recovery.
Verify the embedded prompt from the oc-web checkout with
`bun scripts/openui-prompt.mjs ../oc-control-plane/internal/agent/prompts/openui-v1.txt`.

Later turns retain authorized Messages from cancelled or failed replies and their outcomes.
A crash before commit can regenerate the report from the completed checkpoint without resuming
the investigative reply.
Slack delivery has its own lease and retries updates to the same provider message. When Slack
Interactivity is enabled, the person who asked can answer a clarification or cancel the reply.
An initial post with an unknown outcome is recorded for review.

Postmortem drafting requires a configured model and uses AgentScope structured output over a
bounded Incident snapshot. OpenCluster verifies citations and revisions before saving.

Findings require citations to successful reads. Failed or skipped reads can explain
limitations. Tool observations carry the Tool Run UUID, effective window, sources, and truncation status.
Action Proposals for obtaining missing evidence may omit citations. Chat and
Investigation streams send the current execution snapshot on connect and reconnect.
Chat can request incremental text directly from the running control-plane process between snapshots.
Snapshot-only clients receive changes on the regular execution poll.
The current provisional text is retained in memory, not stored in PostgreSQL. Browser reconnects
to the same running process restore that text; a process restart recovers durable execution
state, not the unfinished text. Live Chat text requires a single control-plane replica for now.
Model-call resets and execution state changes send full snapshots. A terminal snapshot links to the committed
Investigation or includes the committed Chat Message. Expired executions available for
another claim appear as queued. Active Tools stay above recent results, and interrupted
attempts are distinguishable from failed reads. Tool completion appears after the
Tool Run's provenance is recorded. When web Chat needs an essential clarification, the original
Message author can answer the pending question after reconnecting. The answer resumes the same
execution. Later Chat Messages remain queued until that execution finishes or is cancelled.
Operational JSON logs correlate Investigations and Tool executions with trace identifiers.
Routine requests and successful health probes log at DEBUG, with durations in milliseconds.

### Relay

The Relay runs inside the customer environment and opens an outbound gRPC session to the
control plane.

It executes approved Kubernetes capabilities close to the cluster, while Kubernetes
credentials remain inside the customer boundary. The control plane never receives those
cluster credentials.

### Investigation flow

```text
Alert / operator question
          │
          ▼
   Incident / Conversation
          │
          ▼
     Investigation
          │
          ▼
   Eligible Integrations
          │
          ▼
       Tool Runs
          │
          ▼
      Conclusion
   ┌──────┼─────────┐
   │      │         │
Findings Actions Limitations
```

See [ARCHITECTURE.md](./ARCHITECTURE.md) for the complete design.

## Security

- Tenant-owned data is explicitly scoped to an Organization.
- Connected content and Conversation Messages are treated as untrusted data.
- Tools are available only through verified Integration capabilities.
- Credentials are sealed or digested and are not exposed through product APIs.
- Material Findings cite supporting Tool Runs.
- Current Action Proposals do not execute production changes.

See [SECURITY.md](./SECURITY.md) and the
[security documentation](https://docs.open-cluster.io/security/overview).

## Quick start

OpenRouter uses provider output defaults for ordinary generation. Direct Anthropic requests
use the selected model's SDK output allowance or the SDK default for an unknown model.

For a local installation, choose a provider and exact model and save its credential
as `.secrets/model-key`. Preparation generates the bundled PostgreSQL credentials
and a persistent encryption key. Keep the key with your recovery materials.

```bash
sh deploy/compose/prepare.sh openrouter '<MODEL_ID>'
docker compose --env-file .secrets/compose.env -f deploy/compose/compose.yaml run --build --rm migration &&
docker compose --env-file .secrets/compose.env -f deploy/compose/compose.yaml up -d
```
Run one migration command at a time per database before starting the control plane for a
new installation or release. Repeating the command skips applied migrations. The control
plane checks schema compatibility at startup using a read-only transaction.
Use a fresh database or one with a supported migration history. Back up PostgreSQL
and its encryption key separately before upgrading. Stop the control plane before
applying migrations for a new release.

Follow [Docker Compose setup](https://docs.open-cluster.io/self-hosting/docker-compose) for installation and private initial signup.
Open the web console (`/auth` in oc-web) over a trusted private connection and choose
**Sign up** to create the first account and sign in. Keep the deployment private
until the first Admin is created. A fresh or reset database allows the first caller to claim Admin.
The standalone backend uses port `8081`. Its default local public origin is
`http://localhost:8081`. A separately deployed frontend must provide its own verified routing.
Helm requires `server.publicURL` to be set to the deployment's actual public origin.

## Development

Named PostgreSQL queries live under `internal/store/postgres/queries/`, grouped by capability.
After changing a named PostgreSQL query, run `make sqlc-generate` with the
pinned tools from `make tools`. Run `make sqlc-check` to check generated
code against the committed files.
Use `pgx.BeginFunc` for new mutation transactions. Bind generated queries with
`WithTx` so an audited mutation and its Audit Event commit together.

```bash
make tools
make test-short
make verify
```

The full container-backed root-module suite runs packages sequentially to preserve
shared test-container lifetimes. Race detection remains enabled.

Run `go test -race ./internal/agent` to verify the AgentScope foundation against
local provider fixtures. The tests require no model credentials.
Run `go test -race ./test/postgres -run '^TestNativeToolkit'` to verify native
Tool dispatch, current authorization, and evidence persistence with PostgreSQL.
Relay job and session SQL uses the named queries in `internal/store/postgres/queries`.
Run `make sqlc-check` to verify the generated bindings.

See [CONTRIBUTING.md](./CONTRIBUTING.md) before submitting changes.

## Documentation

- [Product documentation](https://docs.open-cluster.io/)
- [Architecture](./ARCHITECTURE.md)
- [Domain glossary](./CONTEXT.md)
- [Roadmap](./ROADMAP.md)

## Contributing

Start with [CONTRIBUTING.md](./CONTRIBUTING.md). The project’s support, governance, maintainers, and roadmap are
documented in [SUPPORT.md](./SUPPORT.md),
[GOVERNANCE.md](./GOVERNANCE.md), [MAINTAINERS.md](./MAINTAINERS.md), and
[ROADMAP.md](./ROADMAP.md).
