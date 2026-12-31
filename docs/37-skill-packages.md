# 37. Skill packages

> *For the Chinese version, see [37-skill-packages.zh.md](37-skill-packages.zh.md).*

A Skill is a software package. The kernel loads a directory that contains
`skill.yaml`, an entrypoint, and golden fixtures. New packages also declare a
SemVer version, capabilities, permissions, exact dependency pins, input and
output schemas, and a lockfile of content hashes. The same inputs then produce
an explainable resolution record.

## Package layout

```
my-skill/
  skill.yaml
  SKILL.md
  tests/golden-input.json
  tests/golden-output.json
  skill.lock.json      # required for package v2
  skill.sig.json       # optional Ed25519 signature
```

`package.schema` may be `agentos.dev/skill-package/v1` or
`agentos.dev/skill-package/v2`.

### v1 compatibility

Existing v1 packages still load. Missing SemVer, capabilities, permissions,
schemas, or a lockfile produce warnings. They do not silently become v2.

### v2 contract

A v2 manifest must include:

- `metadata.version` as exact SemVer `MAJOR.MINOR.PATCH`
- `spec.capabilities` and `spec.permissions` (use `["none"]` when empty)
- `spec.dependencies` as a list of `{iri, version}` pins; version ranges are rejected
- `spec.input_schema` and `spec.output_schema`
- `package.golden_input_sha256` and `package.golden_output_sha256`
- `skill.lock.json` whose file hashes match the directory

Paths in the manifest must stay inside the package directory. `..` and
absolute paths are rejected.

## Lockfile

`skill pack <dir>` writes `skill.lock.json`:

- every package file except the lockfile and signature file
- SHA-256 of each file
- `content_sha256` over the sorted file list

`skill verify <dir>` fails if any file was added, removed, or rewritten.

## Trust model

The kernel ships one Ed25519 **public** key in
`src/tools/default_skill_trust.rs`. The eight built-in skills carry signatures
that verify against that key. The matching private key is generated locally,
used to sign, and discarded; it is never committed.

Developers who publish their own skills generate a separate keypair:

```bash
cargo run --locked --bin skill -- trust-init
```

That writes `data/skill-trust/publisher.key` (mode 600, gitignored) and
`publisher.pub`. Point `AGENTOS_SKILL_TRUSTED_KEYS` or
`AGENTOS_SKILL_TRUSTED_KEYS_FILE` at the public key. To sign skills at
admission, set `AGENTOS_SKILL_SIGNING_KEY_FILE` to the private key path.
Never commit a private key.

Two trust anchors apply. Built-in `iri://skills/*` skills verify only against
the committed kernel public key. Keys appended by the deploy process through
`AGENTOS_SKILL_TRUSTED_KEYS` or `AGENTOS_SKILL_TRUSTED_KEYS_FILE` verify
tenant and package skills only. Those keys cannot verify or sign a built-in
skill. Admission signing with `AGENTOS_SKILL_SIGNING_KEY_FILE` also skips
built-in skills.

`GET /api/v1/skills` reports `signature_status`, `publication_status`,
`published`, and `runtime_access`. Only a verified signature is `published`
with `runtime_access: allowed`. Unsigned, untrusted, or invalid skills stay
`restricted` and cannot execute. The tool executor refuses a skill whose
signature is not verified. When an executor call is by name and several
registered skills share that name, every one of them must verify. `POST /mcp`
`tools/call` refuses an unverified signature on the skill IRI named by the
exposure record. It does not check other skills that share that name. A
standalone executor with no skill registry refuses every skill call, including
a custom skill name that is not a default skill and does not use an `iri://`
or `skill://` prefix. That refusal applies whether the skill was registered
with `register` or `register_skill_handler`. Ordinary builtin tools that are
not skills still run.
A missing trust anchor does not skip signature-byte checks and does not make
a skill executable. When an invocation records a resolved skill pin, the
executor refuses a different revision or content hash. When no pin is
recorded, the current revision runs. A newly signed revision then takes
effect. An ordinary `POST /mcp` request is not an invocation: it has no
recorded pin, callers cannot set or clear a pin, and the call runs the
current signed revision.

Registration refuses case, encoding, and spacing variants that can be
confused with built-in `iri://skills/`. Canonical built-in IRIs stay
reserved. Tenant `skill://` IRIs are unchanged.

The runtime skill signature covers `skill_iri`, `name`, `version`,
`category`, `security_level`, and `compiled_template`. It does not cover
`allowed_roles`, input or output schema, or input/output mapping. Changing
that payload would invalidate the committed built-in signatures, and the
kernel private key is not in the repository. When
`AGENTOS_SKILL_SIGNING_KEY_FILE` is set, admission may server-sign an
unsigned tenant or package skill, including a tenant DA market publish.
That remains the migration path. Built-in skills are not server-signed.

Admission lint also checks `compiled_template` before the skill is trusted:
the text must stay within 512 KiB and JSON depth 64. The lint scan does not
deserialize the template into a parse tree. Input and output schemas are
compiled in the same lint stage, and the security stage must verify the
Ed25519 signature before publish.

## Compatibility: unsigned user skills

Skills that were stored before this trust rule may still be in the catalog
with `signature_status: unsigned`. They remain listed, but they are
`restricted` and cannot execute. Built-in `iri://skills/*` skills are already
signed against the committed kernel public key.

To publish an existing unsigned user skill:

1. Generate a local publisher keypair. Never commit the private key.

```bash
cargo run --locked --bin skill -- trust-init
```

2. Trust the public key and point the kernel at the private key, then restart
   so the process loads the new trust root:

```bash
export AGENTOS_SKILL_TRUSTED_KEYS_FILE=data/skill-trust/publisher.pub
export AGENTOS_SKILL_SIGNING_KEY_FILE=data/skill-trust/publisher.key
```

3. Re-admit the skill so admission can sign it. Register it again with
   `POST /api/v1/skills`, or rerun the gate with
   `POST /api/v1/skills/pipeline-rerun` and `{"skill_iri":"<iri>"}`.
   Admission signs only when the skill has no signature and
   `AGENTOS_SKILL_SIGNING_KEY_FILE` is set.

4. Confirm `GET /api/v1/skills` reports `signature_status: verified`,
   `publication_status: published`, and `runtime_access: allowed`.

A package directory can also carry `skill.sig.json`. Verify it with
`skill verify <dir> --trusted-key <base64> --require-signature` before import.

## Signatures

Optional `skill.sig.json` uses the existing Ed25519 verifier:

```json
{
  "algorithm": "ed25519",
  "public_key": "<base64>",
  "signature": "<base64>"
}
```

The signed payload is:

```
agentos.dev/skill-package-signature/v1
<content_sha256>
```

`skill verify --trusted-key <base64> --require-signature` fails closed when the
signature is missing or does not match a trusted key.

## CLI

```bash
cargo run --locked --bin skill -- test path/to/skill
cargo run --locked --bin skill -- pack path/to/skill
cargo run --locked --bin skill -- verify path/to/skill
cargo run --locked --bin skill -- migrate path/to/skill
cargo run --locked --bin skill -- trust-init
```

`skill test` checks the manifest, lockfile, frozen golden hashes, JSON Schema
of the golden input and output, and optional deterministic Judge rules. It
does not execute package scripts.

## Migration

```bash
./scripts/migrate_skill_packages.sh path/to/skill-or-parent
```

The script fills missing v2 fields, infers object schemas from golden fixtures
when needed, rewrites `package.schema` to v2, and writes the lockfile.

## Resolution and `agent_id@revision`

Creating an invocation records a `resolution_manifest`:

- pinned `agent_id` and `agent_revision`
- SHA-256 of the revision system prompt
- each skill IRI, version, and content hash
- each knowledge pack id, version, and content hash
- a combined ontology hash
- `resolution_sha256` of the canonical manifest

New agent revisions snapshot the agent's skill list and knowledge-pack ids.
Older revisions without that snapshot fall back to the agent's current lists
and record a warning. Skill and pack lists are sorted before hashing, so the
same pins always produce the same digest.

## Load-time validation

Git import, the skill-package gate, and knowledge-pack load call the same
inspector. Errors name the missing field, path, hash, or signature problem.
