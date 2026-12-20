# 16. Knowledge Ingestion and `/import-graph` Extension Guide

> *A Chinese version is available in [16-knowledge-ingest-import-graph.zh.md](16-knowledge-ingest-import-graph.zh.md).*
>
> Related issue: [#7 Knowledge ingestion and /import-graph](https://github.com/skaiy/wild_agentos/issues/7).
> Related code: `src/api/http/mod.rs`, `src/knowledge_graph/`,
> `src/memory/hyperspace_store.rs`, and `src/blob/`. See
> [Knowledge Graph](07-knowledge-graph.md), [Memory System](03-memory-system.md),
> and the [Isolation Contract](17-isolation-contract.md).

This guide covers the current HTTP ingestion/import paths. It does not replace
the graph kernel. Complete “create base → import sample → query with SPARQL” to
validate an integration.

## 1. Two entry points—do not mix them

| Use case | KB type | Main path | Storage |
|---|---|---|---|
| Unstructured text/file semantic search | `kb_type=vector` | `POST /api/v1/kb/bases/:id/upload`, `.../ingest`, `.../search` | Hyperspace, at claims-minted `vector://{tenant}/{project}` |
| Structured triples/entity graph | `kb_type=graph` | `POST /api/v1/kb/bases/:id/import-graph` | Oxigraph, at claims-minted `graph://{tenant}/{project}` |
| Programmatic node/edge JSON | claims scope | `POST /api/v1/kg/import` | Oxigraph; body `graph` is ignored |
| SPARQL SELECT | claims scope | `POST /api/v1/kg/query` | Oxigraph; client `named_graph` is ignored |

Vector paths accept only vector bases; `import-graph` accepts only graph bases.
Wrong types return `400`.

## 2. Architecture constraints

```mermaid
flowchart LR
  subgraph Hot-swappable
    EMB["Embedding service<br/>ollama / oneapi / fallback"]
  end
  subgraph Fixed foundation
    OXI["Oxigraph graph storage<br/>not replaceable"]
    HS["hyperspace vector storage<br/>not replaceable"]
  end
  UP["upload / ingest"] --> EMB --> HS
  IG["import-graph / kg/import"] --> OXI
  Q["kg/query SPARQL"] --> OXI
  S["kb/.../search"] --> HS
```

| Component | Replaceable | Notes |
|---|---|---|
| Embedding model/service | yes | Configure `embedding` or use `POST /api/v1/embedding/activate`; switching rebuilds the vector index. |
| Graph storage (Oxigraph) | no | The single RDF/SPARQL engine; KB graphs, `kg/*`, and memory L2 share it with named-graph isolation. |
| Vector storage (hyperspace) | no | Embedded HNSW in `crates/hyperspace-engine`; no external vector database. |

Source documents use `BlobStore` (MinIO or LocalFs fallback). If it is disabled,
vector upload can still embed text, but source content is not persisted and
`reindex` skips it.

## 3. Named graph/namespace isolation

HTTP KG/KB/import/query/RAG paths accept only `IsolationClaims` verified at the
authentication boundary. The server mints storage targets; client `graph`,
`named_graph`, `namespace`, and equivalent KB target fields never select a
location. Catalog metadata uses claims-scoped store APIs.

| Type | Claims-minted target | Purpose |
|---|---|---|
| graph | `graph://{tenant}/{project}` | Oxigraph named-graph IRI |
| vector | `vector://{tenant}/{project}` | Hyperspace namespace and JSON-LD named-graph metadata |

Minting validates and constructs names only; it does not migrate data. Historical
`tenant:` graphs/namespaces are neither migrated nor read through. See the
[Isolation Contract](17-isolation-contract.md). `X-Identity` is development
simulation only and never creates `IsolationClaims`; missing or invalid JWT
claims fail closed with `401`/`403`.

## 4. Authentication and common conventions

```bash
export AUTHORIZATION='Authorization: Bearer <verified-jwt>'
```

The examples use `http://127.0.0.1:8080`. A single upload/import body is limited
to **60MB** by `KB_UPLOAD_MAX_BYTES`.

### Online corpus ingestion

Current `main` also provides claims-scoped online corpus jobs under
`/api/v1/online-corpus-jobs`, including list/create, per-job read, cancel, run,
and `/observability` endpoints. Watchers are enabled by default and enqueue
the same governed job path; entity-resolution suggestions require approval and
are never auto-merged. A failure to persist the job catalog returns `500`
with `error: catalog_store_failed` and does not include a filesystem path,
errno, or operating-system text. See the
[Ontology Knowledge Engineering Pipeline](21-ontology-knowledge-engineering-pipeline.md).

## 5. Create a base

Create a graph base:

```http
POST /api/v1/kb/bases
Content-Type: application/json
Authorization: Bearer <verified-jwt>
```

```json
{
  "name": "Fault-code example graph",
  "description": "issue#7 minimal import sample",
  "kb_type": "graph",
  "category_id": null
}
```

The `201` response contains an `id`, `status: "created"`, and a base whose
`graph` is `graph://<tenant>/<project>`. Keep the `id`; do not use response
storage fields or client-provided values as routing parameters.

A vector base is optional:

```json
{
  "name": "Repair-manual vector base",
  "kb_type": "vector",
  "description": "plain-text semantic retrieval"
}
```

It writes to `vector://<tenant>/<project>`. Read-only APIs are
`GET /api/v1/kb/bases`, `GET /api/v1/kb/bases/:id/stats`, and
`DELETE /api/v1/kb/bases/:id`; deleting a graph base clears its named graph.

## 6. Graph import: `POST /api/v1/kb/bases/:id/import-graph`

This endpoint requires `kb_type=graph`. Multipart fields are:

| Field | Required | Notes |
|---|---|---|
| `file` | when importing a file | A `schema` alone is allowed. |
| `format` | no | `csv`, `jsonl`, or `triples` (`nt`/`ttl` aliases); inferred from extension, otherwise `csv`. |
| `schema` | no | Any text, stored as named-graph `kbSchema` metadata. |
| `clear_before` | no | `true`/`1`/`yes` clears existing triples from the claims-minted graph. |

Extensions infer `.jsonl`/`.json` as JSONL, `.nt`/`.ttl`/`.triples` as triples,
and all others as CSV. `format=cypher` is explicitly rejected because Oxigraph
uses SPARQL.

### CSV

Header names are case-insensitive and may be `subject|s`,
`predicate|p|relation|rel`, `object|o`, and optional
`object_type|otype|type`; otherwise columns 0/1/2 are used. Short subjects and
predicates become `iri://entity/{sanitize}` and `iri://relation/{sanitize}`.
Existing `http(s)://` / `iri://` values remain unchanged. `object_type=iri`
forces an IRI; `literal` forces a literal.

```csv
subject,predicate,object,object_type
BMS_a067,rdf:type,http://aps.local/ontology/FaultCode,iri
BMS_a067,rdfs:label,BMS_a067 — high-voltage battery requires service,literal
BMS_a067,code,BMS_a067,literal
pack1,hasFault,BMS_a067,iri
```

`rdf:`, `rdfs:`, and `aps:` are expanded by `expand_iri`; a short property such
as `code` becomes `iri://relation/code`. Use a full predicate IRI in CSV when
it must align with the `kg/import` property IRI
`https://agentos.ontology/meta/code`.

```bash
KB_ID=<graph-base-uuid>
curl -sS -X POST "http://127.0.0.1:8080/api/v1/kb/bases/${KB_ID}/import-graph" \
  -H "$AUTHORIZATION" -F "file=@fault_sample.csv;type=text/csv" \
  -F "format=csv" -F "clear_before=true"
```

A successful response has `status: "imported"`, the claims-minted `graph`,
`format`, `triples_written`, `entities`, `relations`, and `schema_saved`.

### JSONL and triples

JSONL has one object per line with the CSV keys. Simplified N-Triples accepts
`<s> <p> <o> .` or `<s> <p> "literal" .`; `#` starts a comment. Triples do not
expand short prefixes, so provide complete IRIs.

### Optional RML / Morph-KGC materialization

`POST /api/v1/kb/bases/:id/materialize-rml` is a separate, opt-in batch path
for RML/R2RML mappings. It does **not** replace or alter `import-graph`:
continue to use CSV, JSONL, and simplified NT/TTL with that endpoint.

WAO does not link Morph-KGC into the Rust binary. Instead, an operator runs an
out-of-process executable and explicitly configures its absolute path:

```bash
# In a dedicated worker image/virtualenv. Morph-KGC is Apache-2.0.
pip install morph-kgc
chmod +x scripts/morph_kgc_worker.py
export MORPH_KGC_WORKER="$PWD/scripts/morph_kgc_worker.py"
# Optional, bounded to 1–600 seconds (default 60).
export MORPH_KGC_WORKER_TIMEOUT_SECS=60
```

The included adapter `scripts/morph_kgc_worker.py` uses the Apache-2.0
[Morph-KGC](https://github.com/morph-kgc/morph-kgc) package and must be treated
as a trusted operator-managed sidecar. It receives a fresh temporary source
directory, mapping path, and output path; it returns N-Triples only. For
stronger OS/container isolation, point `MORPH_KGC_WORKER` at a wrapper that
dispatches to the isolated worker. Do not point it at a user-controlled
executable.

The endpoint accepts multipart `mapping`, one or more named `source` files,
and optional `clear_before`; it deliberately accepts no `graph` or
`named_graph`. Verified `IsolationClaims` are mandatory and WAO writes the
worker output through the usual claims-minted Oxigraph path. Each successful
materialization records a generated run IRI, a mapping version (its SHA-256),
and every source file SHA-256 in that same graph.

The minimal checked-in example has a CSV source plus RML mapping:

```bash
KB_ID=<graph-base-uuid>
curl -sS -X POST "http://127.0.0.1:8080/api/v1/kb/bases/${KB_ID}/materialize-rml" \
  -H "$AUTHORIZATION" \
  -F "mapping=@scripts/examples/morph-kgc/assets.rml.ttl;type=text/turtle" \
  -F "source=@scripts/examples/morph-kgc/assets.csv;type=text/csv" \
  -F "clear_before=true"
```

Success returns `status: "materialized"` with `triples_written > 0`,
`mapping_version` / `mapping_checksum`, and `source_checksums`. Missing verified claims returns
`401`; an unset worker returns `503`; worker failure or invalid output returns
`502`. The mapping is evaluated by the separately operated worker, so it must
not be accepted from an untrusted tenant without an isolation policy around
that worker.

## 7. Programmatic import: `POST /api/v1/kg/import`

`KgImportRequest` writes `NodeDef` / `EdgeDef` through `RdfMapper` without a KB
record. `nodes` is required (`id`, `node_type`, `label`, optionally
`description`/`properties`); `edges` defaults to `[]`; `graph` is accepted for
compatibility but ignored; and `clear_before` defaults to **true**. Entities are
`iri://entity/{sanitize(id)}`, `node_type` maps to `rdf:type`, `label` maps to
`rdfs:label`, and short property keys receive
`https://agentos.ontology/meta/`.

## 8. SPARQL: `POST /api/v1/kg/query`

```json
{
  "sparql": "SELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 20",
  "named_graph": "client-selected-graph-is-ignored"
}
```

`sparql` is required; `named_graph` is compatibility input only. The server
queries the claims-minted graph. Syntax failures return `400` with
`{ "error": "..." }`.

## 9. Vector ingestion (`upload` / `ingest`)

`POST /api/v1/kb/bases/:id/ingest` accepts:

```json
{ "text": "one text segment", "texts": ["one of many", "another"] }
```

It is vector-base only; at least one nonempty segment is required. Text is
chunked at roughly **500 characters** and embedded. Success returns
`{ "status": "ingested", "chunks": N, "namespace": "vector://<tenant>/<project>" }`;
an unavailable embedding service returns `503`.

`POST /api/v1/kb/bases/:id/upload` is multipart. `file` can repeat,
`chunk_size` is 50–4000 (default 500), and `min_importance` is 0.0–1.0
(default 0.5). The request may supply any `chunk_strategy`, but only `fixed` is
implemented and returned. Parsable extensions are `.txt`, `.md`, `.markdown`,
`.csv`, `.log`, `.json`, and `.jsonl`. PDF/Word files are recorded as
`status=stored` (when Blob is available) with `skipped_reason`; they are not
vectorized.

Search uses `POST /api/v1/kb/bases/:id/search` with `{ "query", "limit?" }`
(default 5, clamped 1–20). Documents and rebuilding use
`GET /api/v1/kb/bases/:id/documents` and
`POST /api/v1/kb/bases/:id/reindex`.

## 10. Embedding is replaceable; foundations are not

### Legacy catalog scope backfill

`kb-catalog-backfill --data-root <PATH>` is an explicit dry-run command for
catalog records missing `tenant_id` or `project_id`. It lists every unscoped KB
and any document-level scope evidence. Pass `--apply` only after review: it
assigns a scope when exactly one tenant/project pair is evidenced, skips
ambiguous or evidence-free records, and is idempotent. Runtime reads never
infer a scope from an unscoped record.
Stop Core before applying the backfill.
Use `--assign <kb_id>=<tenant>/<project>` for an evidence-free record; repeat
the option for multiple records. Existing scope fields are never overwritten:
conflicting evidence or assignments are reported and skipped.
If an interrupted operation leaves `.knowledge_bases.json.tmp`, review and
remove it manually before retrying.

`src/config/settings.rs` configures `embedding`: `ollama` by default, plus
`oneapi` and `fallback`. Changing it hot-switches vector dimensions/model and
queues `reindex`; `POST /api/v1/embedding/activate` activates a registered
embedding model. Replacing an embedding does not replace Hyperspace, and old
vectors require rebuilding. Graph queries always use Oxigraph SPARQL.

## 11. Minimum acceptance checklist

1. Create `kb_type=graph` and retain its `id`/`graph`.
2. Upload the CSV through `import-graph` with `clear_before=true`; verify
   `status=imported` and `triples_written>0`.
3. Query through `kg/query` with a verified JWT; verify a fault-code label in
   the claims-minted graph and `count>=1`.
4. Optionally create a vector base, upload TXT, then search successfully.
5. Do not introduce assumptions that replace Oxigraph, Hyperspace, or the graph
   kernel.

## 12. Common errors

| HTTP | Typical error | Resolution |
|---|---|---|
| 404 | `knowledge base not found` | Check `:id`. |
| 400 | graph-base-only triple import | `import-graph` was sent to a vector base. |
| 400 | vector-base-only upload / `ingest` | Upload/ingest was sent to a graph base. |
| 400 | missing file or schema | Check multipart field names and empty files. |
| 400 | unsupported format / Cypher message | Use csv/jsonl/triples. |
| 503 | vector storage unavailable (embedding initialization failed) | Fix embedding configuration and hot-switch. |
| 400 query | SPARQL error | Check IRI, `GRAPH`, and prefixes. |

## 13. Toolchain relationship

Agent tools include `knowledge_import_json`, `knowledge_query`, and
`knowledge_import_file` (see `05-tool-system.md` and
`07-knowledge-graph.md`). This guide is for **HTTP extension development**:
admin consoles, batch scripts, and external integrations should use
`/api/v1/kb/*` and `/api/v1/kg/*`. Tool semantics align, but the handler paths
and fields here are authoritative.

## 14. Ontology type drafts from CSV, JSON Schema, OpenAPI, or SQL DDL

`POST /api/v1/ontology/type-drafts/from-csv` and
`POST /api/v1/ontology/type-drafts/from-json-schema` provide a deliberately
small, review-first bridge from input schemas to ontology metadata. The
additional `/from-openapi` (OpenAPI 3 component schemas) and `/from-sql-ddl`
(a `CREATE TABLE` subset) endpoints use the same boundary. All require a
verified JWT with `IsolationClaims`; drafts are stored only in the caller's
claims-scoped draft graph, never in production ontology metadata.

CSV uses only its headers and proposes one `ObjectType`; each property starts as
`string`. JSON Schema maps root `properties` to properties (string, integer,
number, boolean, date-time, and string enums). OpenAPI reads object component
schemas; it includes relationships only from an `x-ontology-links` annotation
or optional request `links`. SQL DDL reads tables, columns, primary keys, and
explicit `FOREIGN KEY` / `REFERENCES` clauses. No adapter guesses relationships:
only caller input, annotations, or explicit foreign-key evidence can form a
`LinkType` draft. Neither adapter creates `ActionType`s.

```json
POST /api/v1/ontology/type-drafts/from-csv
{
  "csv": "asset_id,display_name,active\nA-1,Inverter,true\n",
  "object_id": "imported asset",
  "label": "Imported Asset"
}
```

The response has `draft_id` and `preview`. Inspect and edit the draft through
the normal type workflow as needed, then promote it explicitly:

```json
POST /api/v1/ontology/type-drafts/<draft_id>/promote
{ "confirm": true }
```

Promotion again requires verified claims. Before writing it compares every
draft type whose ID already exists in production. Adding a property is
compatible. Removing or renaming a property, restricting a property, changing
a property type, changing LinkType cardinality, or changing a LinkType endpoint
is breaking and is rejected by default with a `409` and a machine-readable
`compatibility_changes` list. Omitted types do not mean deletion: a draft is
never treated as a whole-ontology replacement.

A reviewed breaking change must be explicit and traceable:

```json
POST /api/v1/ontology/type-drafts/<draft_id>/promote
{
  "confirm": true,
  "force_breaking": true,
  "audit": {
    "reason": "Approved source-schema retirement",
    "ticket": "ENG-152"
  }
}
```

For a breaking promotion, `force_breaking: true` and non-empty
`audit.reason`/`audit.ticket` are both mandatory. The service records the
verified actor, tenant/project, timestamp, compatibility decision, and supplied
audit fields in an append-only promotion audit record before removing the
draft. This preserves a replayable trail; production types are never silently
broken. After success, `GET /api/v1/ontology/types` exposes the promoted types.

This is a semi-automatic draft helper, not a full Palantir-style ontology
pipeline: there is no automatic semantic inference, no automatic action
generation, and no replacement for Oxigraph.

### 14.1 Pre-kernel schema induction

`POST /api/v1/ontology/type-drafts/from-induction` accepts a corpus and/or a
candidate terminology list and produces a `TypeDraftBundle` with ambiguity and
overly broad candidate warnings. Candidate terms can be prepared by a human,
an LLM, or a versioned rule engine; this endpoint performs only conservative
draft construction and never calls an LLM itself.

```json
POST /api/v1/ontology/type-drafts/from-induction
{
  "candidate_terms": ["Field Sensor", "record"],
  "documents": [{
    "id": "maintenance-handbook-v2",
    "text": "Field Sensor readings are collected. Field Sensor alerts are reviewed."
  }],
  "model_version": "terms-assistant-1",
  "rule_version": "terminology-v1"
}
```

The persisted draft records `model_version` when supplied, `rule_version`, and
the source document IDs. Document text is used to find repeated title-case
terms but is not persisted in the draft. The response remains a claims-scoped
draft, with no `LinkType` or `ActionType`; it is absent from `GET
/api/v1/ontology/types` until the existing explicit `{ "confirm": true }`
promotion endpoint is called. This pre-kernel schema work is distinct from
runtime constrained extraction, which creates instances only under already
promoted types.
