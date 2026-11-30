# OpenCluster domain glossary

Use these terms in code, APIs, tests, and documentation. Each term names one product
concept; do not introduce a synonym for the same record.

## Organization

The tenant boundary. Every durable customer-owned record has an explicit Organization,
and every query predicates on its identifier. Authentication resolves it from the User's
current Membership; a credential does not store it, and a request cannot select it through
a path, header, query, or body.

## User

A person who can sign in. A Membership is a User's current relation to one Organization,
with a fixed Admin, Editor, or Viewer role and no separate identity or inactive state.

## Principal

The authenticated User for one request. It carries one current Organization Membership,
source address, and request identifier used for authorization and audit attribution.
Automation is background execution or system audit attribution, not an authenticated
HTTP identity.

## Integration

One configured installation belonging to an Organization, such as Production
Alertmanager or the platform Slack workspace. It holds non-secret configuration,
verified capability grants, explicit provider installation identity, and sealed or digested
credentials where required.

## Provider Installation

The durable provider-side identity bound to an Integration after provider authorization.
It supports reconnect matching, exclusive provider ownership, and inbound routing. It is
backend state, not a setup guide or the signal that makes Connect appear in the console.

## Tool

A bounded operation offered by an Integration. Its definition has one complete description,
its arguments, and any verified grants required for availability. An external call may state
an operator-visible purpose; this explanatory metadata does not authorize execution.
The operation name is stable across Integrations. When several eligible Integrations offer it,
the invocation selects an Integration separately; one eligible Integration binds automatically.

## Alert Event

One normalized alert occurrence received through a webhook. Its text remains untrusted.
Redelivery is idempotent, and its source timestamps remain distinct from receipt time.

## Webhook Delivery

One accepted inbound webhook request retained for durable idempotency. It is not an API
resource or a work lifecycle. Alert effects and native Slack Chat admission commit during intake.

## Incident

The operational occurrence Alert Events belong to using the alert source’s own grouping
identity. An Incident is provisional grouping, not a causal claim. It resolves when none
of its Alert Events is firing.

## Investigation

One bounded evidence-gathering task about an Incident or operator question. It progresses
from queued to running and terminates as concluded, cancelled, or failed. Running means
assigned to a worker, including expired execution awaiting recovery. AgentScope can
resume unfinished execution. A new Investigation can reference a Conversation and owns
its execution and checkpoint. Completed reports remain immutable.

## Conversation

The durable history of a Chat. Its immutable Source is `web` or `slack`. It contains
ordered visible Messages. Web and Slack Chat each use their Conversation checkpoint across replies.
Slack Conversations belong to a verified Provider Installation and its originating thread.
Slack delivery tracks the posted message and retries independently of Chat reasoning.

## Message

One ordered entry in a Conversation. Its role is `user` or `assistant`; the Conversation
Source determines how a user Message is attributed. A user Message admits one Chat execution.
Slack author IDs identify participants in Slack. Messages assigned to a historical Investigation are the request for that turn.

## Finding

A factual statement established by an Investigation and supported by Tool Run references.
New Findings use `cause`, `contributing_factor`, or `observation`. Causal Findings state
the mechanism that produced impact. A hypothesis can be ruled out, supported, or unresolved.
Historical Findings can still use `ruled_out`.

## Tool Run

One attempted Tool execution with a stable UUID allocated before dispatch. Agent executions
own their Tool Runs. Existing Investigation runs retain their one-based citation ordinals.
A completed Tool Run records Integration, purpose, arguments, bounded window, outcome,
truncation, summary, and source identifiers.

## Action Proposal

A recommendation with a title, rationale, and verification procedure. Cite supporting Tool Runs
when available. A proposed diagnostic read can address missing evidence.
OpenCluster does not execute it.

## Relay

The customer-side process that opens an outbound session to the control plane and executes
the closed Kubernetes capability protocol. It belongs to one Organization and keeps
cluster credentials inside the customer boundary.

## Relay Job

One durable Relay capability execution. It is leased and fenced so it is neither lost nor
recorded twice, and it names the Integration and Relay involved.
Agent execution work links to the owning Tool Run so cancellation stays scoped to that execution.

## Postmortem

One operator-triggered draft per resolved Incident. It draws from Alert Events,
Investigation events, Tool Runs, cited Findings, Conversation testimony, resolution state,
and explicit operator input. It remains draft until reviewed, and missing impact, owners,
deadlines, or resolution facts read `Needs human input.`
