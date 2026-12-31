# 39. Ontology Action Preview, Approval, and Time-Travel

> *A Chinese version is available in [39-action-preview.zh.md](39-action-preview.zh.md).*

An agent must not change the live ontology without showing what would happen.
This capability runs a typed action on an isolated branch, computes an impact
preview, and only then applies, holds for approval, or rejects the change.

It reuses the existing action types, isolation claims, guardrails, and audit
interface. It is a data-branch overlay, not a process or container sandbox.

## What happens on a proposal

1. The caller must present verified `IsolationClaims`. Missing claims fail
   closed with HTTP 401. Tenant, project, and graph names are minted by the
   server.
2. The engine copies the caller's production graph into
   `graph://{tenant}/{project}/action-branch/{proposal_id}`.
3. The typed action runs on that branch. Production stays unchanged.
4. The engine computes:
   - object, property, and link diffs
   - downstream objects reached by ontology links
   - a permission check for each changed object
   - submission-criteria results
   - guardrail results on the change set and resulting branch
   - estimated side effects declared by the action type
5. The preview is returned as a `ResultHandle` whose ViewTree uses only the
   presentation whitelist: `page`, `section`, `heading`, `text`, `badge`,
   `table`, `list`, `diff_row`, `key_value`, `warning`, `metric`.

## Policy

| Policy | Behavior |
| --- | --- |
| `preview_only` | Keep the branch and preview. Do not apply. High-risk actions still wait for approval. |
| `auto` | Apply immediately when the action is not high-risk and every check passed. |
| `require_approval` | Always hold for a human decision. |

`MarkRecall` is treated as high-risk even under `auto` or `preview_only`.
Whenever approval is required, the proposing actor cannot approve the
proposal, and `apply` refuses until a different principal with the `DA` role
has approved it. Approval records the decision. Apply is a separate step.

If two proposals touch the same objects, the first successful apply wins. The
second apply returns HTTP 409 and does not write production.

## Apply, reject, revert

Apply writes the stored change set to production in one update, records a
before/after snapshot, appends a journal entry, and writes an audit record
through the existing action-audit provenance path. If bookkeeping fails after
the production write, the engine applies the inverse change set so production
does not keep a half-recorded apply. Apply, approve, revert, reject, and
withdraw fail closed if the audit record cannot be written. A failed close
audit leaves the proposal and its branch unchanged. If the audit write
succeeds and a later save or branch drop fails, the proposal and branch are
restored. The audit record stays, because provenance is append-only.
Preview writes still log a provenance failure and continue.

The proposing actor may withdraw their own proposal, including one that is
already `Approved` and not yet applied. That close is recorded as
`withdrawn`. A different actor may reject only with the `DA` role, including
an `Approved` proposal that has not been applied. That close is recorded as
`rejected`. Close terminal states are now `rejected` and `withdrawn`. A
client that only recognizes `rejected` must also recognize `withdrawn`.
`/reject` remains the route for both actions. An optional JSON body may
include a `reason` string. The reason is stored as written and is readable
by callers in the same tenant and project. A reason that looks like a key,
token, `Authorization` header, or password is refused with HTTP 400 and is
not stored. The check refuses credential assignments such as `token=...`,
`secret=...`, `client_secret`, and `access_token`, key prefixes such as
`sk-`, and long base64. Ordinary phrases such as `token bucket resized`,
`secret santa`, `secretary`, and `tokenize` are accepted. An
empty body stays valid for older clients. Any other same-scope caller
receives HTTP 403 and the proposal stays unchanged. Closing drops the
branch and leaves production unchanged. If the proposal was approved,
`decided_by` stays the approver. If it was closed before approval,
`decided_by` stays empty. The closer is stored in `closed_by`. After a
withdraw or reject, apply returns HTTP 409.

Proposal locks are held inside one process. They do not coordinate writers
that share the same store from another process.

Revert applies the inverse change set only when the touched objects still
match the post-apply state. Otherwise it refuses with HTTP 409. Revert
leaves `decided_by` as the original decision maker and stores the reverting
actor in `reverted_by`. If bookkeeping or the audit write fails after the
inverse write, the engine restores the post-apply production state.
Proposal and journal records are replaced in one graph update so a failed
write cannot drop the previous record.

## Time-travel

`GET /api/v1/ontology/action-proposals/:id/time-travel` reconstructs the
ontology snapshot taken after that proposal was applied. A later revert does
not rewrite that snapshot; time-travel still returns the post-apply state.

`POST /api/v1/ontology/action-proposals/:id/replay` restores the pre-apply
snapshot onto a temporary graph, re-runs the stored statements, and reports
whether the recorded diff is reproduced.

## HTTP API

All routes require verified JWT isolation claims.

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/ontology/action-proposals` | Propose an action and compute the preview |
| `GET` | `/api/v1/ontology/action-proposals` | List proposals in the caller's scope |
| `GET` | `/api/v1/ontology/action-proposals/:id` | Read one proposal and its ResultHandle |
| `POST` | `/api/v1/ontology/action-proposals/:id/approve` | Approve; requires the `DA` role and a different actor |
| `POST` | `/api/v1/ontology/action-proposals/:id/reject` | Withdraw as the proposer (`withdrawn`), or reject as a different `DA` (`rejected`) |
| `POST` | `/api/v1/ontology/action-proposals/:id/apply` | Apply a previewed or approved proposal |
| `POST` | `/api/v1/ontology/action-proposals/:id/revert` | Revert an applied proposal |
| `POST` | `/api/v1/ontology/action-proposals/:id/replay` | Replay a past proposal |
| `GET` | `/api/v1/ontology/action-proposals/:id/time-travel` | Reconstruct state as of that apply |

A proposal id from another tenant or project is indistinguishable from a
missing id: both return 404.

## Demo

A new engineer can run the whole story with one command:

```bash
./scripts/demo_action_preview.sh
```

The demo uses an in-memory graph and the fictional objects in
`example-packs/action-preview-ev-repair/scenario.json`. It does not contact a
live server. The printed walkthrough is:

1. **Proposal → branch.** The agent proposes `GenerateRepairOrder`. The engine
   copies production into `graph://demo-tenant/repair/action-branch/{id}`.
   Production triple counts before and after the preview are equal.
2. **Impact preview.** The demo prints added/removed triples, created objects,
   property and link diffs, downstream objects reached by `hasBattery`, each
   permission check, each submission-criterion result, estimated side effects,
   and the ViewTree root.
3. **Approval.** `MarkRecall` stays `PendingApproval` even under `auto`. The
   proposing actor cannot approve or apply it. A different reviewer with the
   `DA` role can approve it, and a later apply writes production.
4. **Atomic apply with audit id.** Applying the repair-order proposal writes
   production, a journal sequence, and a provenance activity IRI.
5. **Conflict.** Two `UpdateBatterySoh` proposals touch `BAT-001`. The demo
   applies both at the same time. One apply wins. The other is refused.
6. **Revert.** Reverting the winning SOH proposal restores the previous battery value.
7. **Time-travel replay.** The demo reconstructs the post-apply snapshot and
   replays the stored statements. The run fails if the recorded diff is not
   reproduced.

## Boundaries

- Custom action types remain non-executable until a generic executor exists.
- Guardrails are the existing SPARQL ASK/COUNT checks, not full SHACL.
- Replay compares the stored statements against the pre-apply snapshot. It
  does not re-mint generated identifiers.
- Direct `POST /api/v1/ontology/actions/:id/invoke` remains available and is
  unchanged.
- Permission checks confirm verified claims, ontology vocabulary, and known
  object types. They are not a full per-object access-control list.
- Proposal locks are in-process only. They do not cover a store shared by
  more than one process.
- Close terminal states are `rejected` and `withdrawn`. Clients that only
  know `rejected` must also recognize `withdrawn`.
- Reject and withdraw fail closed if the audit record cannot be written.
