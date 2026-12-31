# 34. Ontology model

> *A Chinese version is available in [34-ontology-model.zh.md](34-ontology-model.zh.md).*

This document compares the Wild AgentOS (WAO) ontology model with a Foundry-style
ontology and records what this milestone implements. It sits beside
[Knowledge Graph](07-knowledge-graph.md),
[Ontology Action data sandbox](15-ontology-action-sandbox.md),
[Ontology KE pipeline](21-ontology-knowledge-engineering-pipeline.md), and
[Ontology accountability](27-ontology-accountability.md).

The public types live in `src/knowledge_graph/ontology_layer.rs` and
`src/knowledge_graph/ontology_schema.rs`. Ontology branches and proposals are
out of scope here.

## Gap matrix

| Concept | Foundry-style expectation | WAO before this change | This milestone |
|---|---|---|---|
| Object types | Schema for a real-world entity, primary key, title, properties | `ObjectType` with properties, primary key, title | Unchanged shape; optional `implements` and `shared_properties` |
| Link types | Directed links with cardinality, including many-to-many | `LinkType` with `one_to_one` / `one_to_many` / `many_to_one` / `many_to_many` | Same; schema validation rejects unknown endpoints |
| Properties | Named typed fields, required flags, enums | `PropertySpec` with base types and enums | Optional `value_type`, `shared_property`, `struct_type` |
| Shared properties | One property definition reused on many object types | Not modeled | `SharedProperty` on the ontology; object types import by id |
| Value types | Reusable constrained wrappers around a base type | Enums only, no min/max/pattern | `ValueType` with min/max, length, pattern, allowed values |
| Structs | One property holding several typed fields | Not modeled | `StructType`; nested structs rejected |
| Interfaces | Polymorphic contracts; object types implement them | Not modeled | `InterfaceType` with `extends` and link constraints; implementers must match properties and links |
| Action types | Parameters, rules, submission criteria, side effects | Parameters, free-text preconditions, side effects, guardrails | Structured `submission_criteria` checked before invoke, including current-user and object-property conditions; `applies_to` may name an interface |
| Functions | Executable ontology logic | Declarative `FunctionDef` with an expression string | Unchanged; expressions are still not executed here |
| Ontology permissions | Resource and instance permissioning | Isolation claims on runtime graphs; type CRUD requires JWT claims | Optional `permissions.view_roles` / `edit_roles` on object and action types; empty lists keep the claims-only contract. `GET /api/v1/ontology/types` requires verified identity and filters by `view_roles` |
| Pack / schema load | Invalid ontology fails with a field-level error | Example pack checked anchors and SHACL only | Optional `ontology/schema.json` is parsed and validated on pack load, with the file path and JSON line/column on parse failure |
| Branching / proposals | Ontology branches and proposal review | Not in this line | Left to the branches/proposals work |

## What is implemented

### Typed schema validation

`validate_ontology` checks duplicate ids, unknown value-type / struct / interface /
shared-property references, interface implementation, action `applies_to`,
function `applies_to`, and submission-criteria shape. Failures return a path,
a stable code, and a sentence that names the field to fix.

Legacy JSON that omits the new collections still deserializes. Empty lists are
the default.

### Value types and instance checks

A value type wraps `string`, `text`, `integer`, `number`, `boolean`, `date_time`,
or `enum` and may add:

- numeric `min` / `max`
- string `min_length` / `max_length`
- a regular-expression `pattern`
- `allowed_values`

`validate_object_instance` checks required properties, base types, enums, value
types, and struct fields.

### Shared properties, structs, interfaces

- Shared properties store metadata once. Object types list shared-property ids.
- Structs group fields. A struct field cannot itself be a struct.
- Interfaces declare properties and optional link constraints. An object type
  lists `implements`. The implementer must provide each interface property with
  the same base type, required interface properties must be required on the
  object type, and each interface link must exist with the same id, target, and
  cardinality.

### Action submission criteria

An action type may declare `submission_criteria`:

- `param` comparisons: `eq`, `ne`, `lt`, `lte`, `gt`, `gte`, `matches`, `in`,
  `is_empty`, `is_not_empty`
- `current_user` checks against verified `actor_id`, `tenant_id`, `project_id`,
  or `role`
- `object_property` checks against the target instance; invoke loads those
  properties from the claims graph and fails closed if they are missing
- `all`, `any`, and `not` combinators
- a `failure_message` shown when the criterion fails

`POST /api/v1/ontology/actions/:id/invoke` evaluates these criteria, and any
parameter value types, **before** the executable-action check, dry-run SPARQL,
or staging writes. The seeded `UpdateBatterySoh` action requires `soh` between
0 and 100. A submission that fails those checks returns HTTP 400 even when the
action is not yet executable. Preview workflows can call
`validate_action_submission_with_context` with the same `SubmissionContext`.

An action may set `applies_to` to an interface. Invoke then requires
`object_type` naming an implementer. `resolve_action_object_type` is the shared
check: the named type must implement the interface, including through
`extends`. That implementer check runs even when `target` is omitted. When
`target` is also present, `object_type` must match the stored instance type or
invoke returns HTTP 400. A custom interface action that passes those checks
still returns HTTP 422 and does not write. Object-property criteria on an
interface action must name a property declared by that interface. If the target
instance cannot be loaded, those criteria fail closed even when nested under
`not`.

### Ontology permissions

Object types and action types may declare `permissions.view_roles` and
`permissions.edit_roles`. Empty lists keep the previous claims-only contract.
When `edit_roles` is set, type upsert, type delete, draft promotion that
overwrites an existing object type, and action invoke require one of those
roles or `PLATFORM_ADMIN`. A definition read failure during those checks
returns HTTP 500. Draft promotion keeps existing `permissions` when the draft
omits them. When `view_roles` is set, `GET /api/v1/ontology/types` omits that
object type or action type unless the caller holds one of those roles or
`PLATFORM_ADMIN`. Empty `view_roles` keep the type visible to any caller with
verified identity. A hidden object type id is also omitted from link
`source`/`target`, function `applies_to`, interface link `target`, and any
remaining action `applies_to` or side-effect `target_object_type`. A link,
function, or action that would otherwise name a hidden object type is omitted.

`GET /api/v1/ontology/types` requires a verified identity by default.
Unauthenticated requests receive HTTP 401 and do not receive role names or
criterion comparison values. The response is the global type catalog and does
not include tenant instance data. There is no anonymous-read compatibility
switch for this route.

Ontology type definitions are stored under a globally fixed domain key
(`ONT_DOMAIN`). The catalog is shared across tenants and is not partitioned
per tenant. Runtime instance data stays on tenant claims graphs.

Free-text `preconditions` remain descriptive. Runtime object-existence checks
stay in the existing action handlers.

### Pack load

The EV-repair example pack adds `ontology/schema.json` and
`package.ontology_schema`. The pack gate:

1. Validates the seeded `ev-repair` ontology.
2. If `package.ontology_schema` is present, parses that JSON as an
   `OntologyDefinition` and rejects the pack with the file path, the named
   field, and a sentence that says how to fix it. JSON parse failures include
   line and column.
3. Keeps the existing anchor, SHACL, Skill, and golden-fixture checks.

Packs that omit `ontology_schema` still load. The showcase pack includes the
file so the new model is visible in CI.

## Compatibility

- Existing object, link, action, and function JSON remains valid.
- Existing knowledge-pack v1 manifests remain valid when they omit
  `ontology_schema`.
- `GET /api/v1/ontology/types` adds `value_types`, `shared_properties`,
  `interfaces`, and `structs`. Older clients that ignore unknown fields keep
  working.
- Stored meta snapshots without the new domain predicates load as empty lists.
- **Migration:** `GET /api/v1/ontology/types` previously answered without
  credentials and returned every type, including role names and criterion
  comparison values. Callers must now send a verified identity. Types whose
  `view_roles` do not include the caller are omitted from the catalog.
  There is no environment switch that restores anonymous reads of this route.

## Remaining gaps

- Functions are still declarations; there is no isolated function runtime.
- Ontology permissions are type-level role lists, not Foundry-style project
  roles, markings, or instance ACLs. Runtime data access continues to use
  verified isolation claims.
- Interface-targeted actions resolve one concrete implementer per invoke; they
  do not yet fan out across every implementer.
- Current-user groups are modeled as roles on the verified identity, not as a
  separate group directory.
- Ontology branching and proposals are not part of this document's
  implementation.
- Graph instance writes are not yet re-validated against value types on every
  SPARQL update; action submission and explicit instance validation are the
  current enforcement points.
- Action preview and replay stay in the preview line; this module only exposes
  reusable validation types.
