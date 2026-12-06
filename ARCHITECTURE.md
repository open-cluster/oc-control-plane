# Architecture

OpenCluster has two execution boundaries:

- The control plane owns durable Organization-scoped product state, the public API,
  webhook intake, Chat and Investigation coordination, and audit events. It runs AgentScope for
  model calls, Tool scheduling, context compaction, and reply recovery.
- The Relay runs inside the customer boundary, opens an outbound gRPC session, and performs
  the closed Kubernetes read capability protocol. The control plane has no Kubernetes
  library and receives no cluster credential.

PostgreSQL is the only deployment database. The storage adapter owns runtime queries, and
every customer-owned statement keeps the Organization predicate explicit. The standalone
migration command applies schema changes before deployment. The control plane checks the
migration ledger read-only before starting listeners and workers.

## Alert Event to proposed action

The following path is the primary product walkthrough.

1. **Webhook intake** authenticates an Alertmanager delivery, bounds its body, normalizes
   it, and deduplicates redelivery by digest. Connected text remains untrusted data.
2. **Alert Event** records what fired, its source identity, source timestamps, labels, and
   annotations. Intake never decides a cause.
3. **Incident** groups Alert Events using the source’s grouping identity. The first alert
   creates the Incident and, when an Agent is available, its automatic Investigation.
   Alert intake does not create a Conversation. Resolution occurs when no grouped Alert
   Event remains firing.
4. **Conversation and Investigation** have independent lifecycles. Web and Slack Messages
   enter shared Chat execution without opening an Investigation. Chat checkpoints preserve
   context across replies. Alert-triggered and explicitly requested Investigations own
   independent execution checkpoints. Historical turns remain readable.
5. **AgentScope** selects reads from a Toolkit built from current authorization and
   verified Integration capabilities. OpenCluster checks current access on Tool admission.
   Tool arguments carry provider-specific input and an optional purpose.
6. **Relay or provider read** dispatches the selected Tool. Slack and GitHub reads leave
   from the control plane. Kubernetes reads become a Relay Job executed through the
   customer’s outbound session.
7. **Tool Run** receives a stable UUID before dispatch and records the Integration,
   purpose, stripped provider input, applied window, outcome, truncation, summary, and
   source identifiers. Agent execution work links Relay Jobs through their Tool Runs.
   The execution lease fences completion of those observations and scopes cancellation.
8. **Execution snapshots** expose authorized startup, Tool activity, and terminal outcomes.
   Tool completion activity follows the commit of its Tool Run. Chat snapshots also expose
   authorized incremental reply text.
9. **Conclusion** generation uses a buffered structured request after the native
   investigative reply completes. OpenCluster validates and commits the Conclusion under
   the execution lease. Chat commits its assistant Message and Conversation checkpoint
   together.
10. **Cited Findings** refer to successful Tool Runs. Causal Findings state a mechanism.
    Tool Run UUIDs address observations. Retained citations preserve their original
    provenance and expose resolved UUIDs when available. Investigation details report unavailable evidence separately
    from the limitations recorded in the Conclusion.
11. **Action Proposals** contain a title, rationale, verification step, and optional
    evidence citations. They are recommendations for the operator.
12. **Delivery** exposes the structured Conclusion through the Investigation API. Slack
    delivers Chat progress and the committed reply under its own lease.

## Retained records

Tool Run UUIDs are the only observation address. Retained reports keep original
citation provenance; the read boundary resolves available references to UUIDs
without rewriting reviewed documents. Postmortem generation receives the
canonical evidence projection, not ordinal addresses.

The stored Message source link remains an authorization input for retained
testimony whose source cannot be recovered from current Conversation ownership.
The retained Investigation-owned Relay cancellation path stops pending jobs
and requests cancellation of leased jobs. New work uses execution-owned Tool
Runs. Do not remove these read and cancellation boundaries without an equivalent
retained-data disposition.

## Postmortem workflow

Resolving an Incident only marks it eligible; no draft and no model execution happens
automatically. An authorized operator requests the first draft. The separate Postmortem
domain gathers the Incident’s Alert Events and timestamps, Tool Runs, cited Findings,
Investigation events, linked Conversation messages, resolution state, and explicit
operator input. One native AgentScope structured generation operation produces the draft.
Without a configured model, generation is unavailable; saved reports remain accessible.

The draft contains title, executive summary, impact, detection, timeline, root causes,
contributing factors, resolution, what went well, what went wrong, detection gaps, action
items, and open questions. Attributed user Messages remain labeled testimony. Missing
human facts remain explicit. Conflicting evidence must be described without inventing a cause.

Regeneration replaces the current draft with a higher audited revision. Human corrections
are audited and preserve explicitly supplied owners and deadlines. Review marks the draft
reviewed and records the reviewer and time.

## AI contract

The investigative reply uses a bounded task, authorized read Tools, and native context.
When several authorized Integrations offer an operation, its arguments require an
integrationId from the eligible sources. AgentScope receives the Conclusion schema in a
separate structured request. Recovery can repeat that request after a crash before commit
while reusing the completed investigative reply. Reads can repeat if interrupted before
AgentScope checkpoints a Tool batch.

OpenCluster validates the report shape, assessment and Finding combinations, and the
presence of a mechanism for causal Findings. PostgreSQL checks cited Tool Run ownership,
availability, and outcome in the completion transaction. These checks establish citation
provenance and report consistency. The operator reviews whether the evidence supports the
explanation.

AgentScope persists whether a reply is active. Its inactive checkpoint can represent a
successful reply, an error, or another terminal outcome. OpenCluster records
`opencluster.completed_reply` with the reply ID only after the successful exit transition.
Recovery checks it before promoting a Chat reply or drafting an Investigation Conclusion.
This prevents a terminal error or a partial reply from becoming durable completed work.

The pinned SDK's default Logrus output can include provider errors with raw payloads.
OpenCluster keeps that output suppressed and uses host-owned structured logs, committed
execution outcomes and PostgreSQL audit records for diagnosis. An OpenRouter credential
rejection during a reply produces a fixed warning with its Organization and execution IDs.

## Trust boundaries

- Authentication resolves a Principal; authorization checks its membership and compiled
  role permission before a domain handler runs.
- File-backed secrets are never environment values. Presentable credentials are sealed;
  inbound secrets are digests.
- Credential-shaped fields are mechanically removed from events, audit details, and logs.
- Provider content, webhook text, and Conversation messages remain untrusted throughout
  storage, prompt rendering, and UI responses.
- Model providers receive only the bounded Chat or Investigation context and Tools authorized for
  that Organization.
- Application audit events and operational Tool Run provenance are distinct records: one
  attributes human mutations, the other explains what evidence the investigator read.

See [CONTEXT.md](./CONTEXT.md) for the product vocabulary and
[SECURITY.md](./SECURITY.md) for threat reporting and deployment guidance.
