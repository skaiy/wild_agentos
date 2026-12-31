use std::path::PathBuf;

use super::manifest::{SkillPackageDocument, PACKAGE_SCHEMA_V1, PACKAGE_SCHEMA_V2};
use super::resolve::{resolve_invocation, skill_content_sha256, ResolveRequest};
use super::verify::{
    inspect_skill_dir, pack_skill_dir, signature_payload, test_skill_dir, write_signature_file,
    VerifyOptions,
};
use super::{migrate_skill_dir, sha256_hex};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/skills")
        .join(name)
}

fn copy_dir(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in walkdir::WalkDir::new(src) {
        let entry = entry.unwrap();
        let rel = entry.path().strip_prefix(src).unwrap();
        let target = dst.join(rel);
        if entry.file_type().is_dir() {
            std::fs::create_dir_all(&target).unwrap();
        } else if entry.file_type().is_file() {
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn v1_package_loads_with_warnings() {
    let report = inspect_skill_dir(&fixture("package-green"), &VerifyOptions::default());
    assert!(report.ok(), "{:?}", report.errors);
    assert_eq!(report.schema, PACKAGE_SCHEMA_V1);
    assert!(
        report
            .warnings
            .iter()
            .any(|w| w.contains("v1") || w.contains("capabilities") || w.contains("lockfile")),
        "expected compatibility warnings, got {:?}",
        report.warnings
    );
}

#[test]
fn v1_red_fixture_still_parses() {
    let yaml = std::fs::read_to_string(fixture("package-red").join("skill.yaml")).unwrap();
    let doc = SkillPackageDocument::parse(&yaml).unwrap();
    assert_eq!(doc.schema, PACKAGE_SCHEMA_V1);
}

#[test]
fn migrate_pack_verify_and_test_round_trip() {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture("package-green"), tmp.path());
    let doc = migrate_skill_dir(tmp.path()).unwrap();
    assert_eq!(doc.schema, PACKAGE_SCHEMA_V2);
    assert!(doc.input_schema.is_some());
    assert!(tmp.path().join("skill.lock.json").is_file());

    let verified = super::verify_skill_dir(tmp.path(), &VerifyOptions::default()).unwrap();
    assert!(verified.lockfile_present);
    assert!(verified.content_sha256.is_some());

    let tested = test_skill_dir(tmp.path()).unwrap();
    assert!(tested.ok());
}

#[test]
fn lockfile_detects_content_drift() {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture("package-green"), tmp.path());
    migrate_skill_dir(tmp.path()).unwrap();
    std::fs::write(tmp.path().join("SKILL.md"), "# rewritten\n").unwrap();
    let report = inspect_skill_dir(tmp.path(), &VerifyOptions::default());
    assert!(!report.ok());
    assert!(
        report.errors.iter().any(|e| e.contains("lockfile")),
        "{:?}",
        report.errors
    );
}

#[test]
fn skill_test_fails_when_golden_input_misses_schema() {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture("package-green"), tmp.path());
    migrate_skill_dir(tmp.path()).unwrap();
    std::fs::write(
        tmp.path().join("tests/golden-input.json"),
        br#"{"nope":true}"#,
    )
    .unwrap();
    // Refresh digest so the failure is the schema, not the frozen hash.
    let digest = sha256_hex(br#"{"nope":true}"#);
    let yaml = std::fs::read_to_string(tmp.path().join("skill.yaml")).unwrap();
    let old = yaml
        .lines()
        .find(|l| l.contains("golden_input_sha256"))
        .unwrap()
        .split(':')
        .nth(1)
        .unwrap()
        .trim()
        .trim_matches('"')
        .to_string();
    let yaml = yaml.replace(&old, &digest);
    std::fs::write(tmp.path().join("skill.yaml"), yaml).unwrap();
    pack_skill_dir(tmp.path()).unwrap();
    let err = test_skill_dir(tmp.path()).unwrap_err();
    assert!(
        err.contains("golden input does not satisfy input_schema"),
        "{err}"
    );
}

#[test]
fn signature_verifies_against_trusted_key() {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture("package-green"), tmp.path());
    migrate_skill_dir(tmp.path()).unwrap();
    let lock = pack_skill_dir(tmp.path()).unwrap();

    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use ed25519_dalek::{Signer, SigningKey};
    let sk = SigningKey::from_bytes(&[7u8; 32]);
    let pk = B64.encode(sk.verifying_key().to_bytes());
    let payload = signature_payload(&lock.content_sha256);
    let sig = B64.encode(sk.sign(payload.as_bytes()).to_bytes());
    write_signature_file(tmp.path(), &pk, &sig).unwrap();
    pack_skill_dir(tmp.path()).unwrap();

    let report = inspect_skill_dir(
        tmp.path(),
        &VerifyOptions {
            trusted_keys: vec![pk],
            require_signature: true,
            require_lockfile: true,
        },
    );
    assert!(report.ok(), "{:?}", report.errors);
    assert_eq!(report.signature_status, "verified");
}

#[test]
fn tampered_signature_is_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture("package-green"), tmp.path());
    migrate_skill_dir(tmp.path()).unwrap();
    let lock = pack_skill_dir(tmp.path()).unwrap();

    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use ed25519_dalek::{Signer, SigningKey};
    let sk = SigningKey::from_bytes(&[7u8; 32]);
    let pk = B64.encode(sk.verifying_key().to_bytes());
    let payload = signature_payload(&lock.content_sha256);
    let sig = B64.encode(sk.sign(payload.as_bytes()).to_bytes());
    write_signature_file(tmp.path(), &pk, &sig).unwrap();
    std::fs::write(tmp.path().join("SKILL.md"), "# tampered\n").unwrap();
    pack_skill_dir(tmp.path()).unwrap();

    let report = inspect_skill_dir(
        tmp.path(),
        &VerifyOptions {
            trusted_keys: vec![pk],
            require_signature: true,
            require_lockfile: true,
        },
    );
    assert!(!report.ok());
    assert_eq!(report.signature_status, "invalid");
}

#[test]
fn signature_bytes_are_checked_without_a_trust_anchor() {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture("package-green"), tmp.path());
    migrate_skill_dir(tmp.path()).unwrap();
    let lock = pack_skill_dir(tmp.path()).unwrap();

    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use ed25519_dalek::{Signer, SigningKey};
    let sk = SigningKey::from_bytes(&[7u8; 32]);
    let pk = B64.encode(sk.verifying_key().to_bytes());
    let payload = signature_payload(&lock.content_sha256);
    let sig = B64.encode(sk.sign(payload.as_bytes()).to_bytes());
    write_signature_file(tmp.path(), &pk, &sig).unwrap();

    let untrusted = inspect_skill_dir(tmp.path(), &VerifyOptions::default());
    assert!(untrusted.ok(), "{:?}", untrusted.errors);
    assert_eq!(untrusted.signature_status, "no_trust_anchor");

    write_signature_file(tmp.path(), &pk, "AAAA").unwrap();
    let invalid = inspect_skill_dir(tmp.path(), &VerifyOptions::default());
    assert!(!invalid.ok());
    assert_eq!(invalid.signature_status, "invalid");
}

#[test]
fn resolution_is_deterministic_and_order_independent() {
    let skills_a = vec!["skill://b".into(), "skill://a".into()];
    let skills_b = vec!["skill://a".into(), "skill://b".into()];
    let packs = vec!["pack-z".into(), "pack-a".into()];
    let lookup_skill = |iri: &str| {
        Some((
            "1.0.0".into(),
            skill_content_sha256(
                iri,
                "1.0.0",
                "{}",
                &serde_json::json!({"type":"object"}),
                &serde_json::json!({"type":"object"}),
            )
            .unwrap(),
        ))
    };
    let lookup_pack = |id: &str| Some(("1.0.0".into(), sha256_hex(id.as_bytes())));

    let first = resolve_invocation(
        &ResolveRequest {
            agent_id: Some("writer"),
            agent_revision: Some("2"),
            system_prompt: Some("Be precise."),
            model: Some("test-model"),
            skill_iris: &skills_a,
            knowledge_pack_ids: &packs,
            skills_from_revision: true,
        },
        lookup_skill,
        lookup_pack,
    )
    .unwrap();
    let second = resolve_invocation(
        &ResolveRequest {
            agent_id: Some("writer"),
            agent_revision: Some("2"),
            system_prompt: Some("Be precise."),
            model: Some("test-model"),
            skill_iris: &skills_b,
            knowledge_pack_ids: &packs,
            skills_from_revision: true,
        },
        lookup_skill,
        lookup_pack,
    )
    .unwrap();
    assert_eq!(first.resolution_sha256, second.resolution_sha256);
    assert_eq!(first.skills[0].iri, "skill://a");
    assert_eq!(first.knowledge_packs[0].id, "pack-a");
    assert_eq!(
        first.prompt_sha256.as_deref(),
        Some(sha256_hex(b"Be precise.").as_str())
    );
}

#[test]
fn invalid_semver_is_rejected_on_v2() {
    let yaml = r#"
metadata:
  iri: skill://x
  name: x
  version: latest
spec:
  capabilities: ["none"]
  permissions: ["none"]
  dependencies: []
  input_schema: {"type":"object"}
  output_schema: {"type":"object"}
package:
  schema: agentos.dev/skill-package/v2
  side_effect_level: none
  visibility: tenant
"#;
    let err = SkillPackageDocument::parse(yaml).unwrap_err();
    assert!(err.contains("SemVer"), "{err}");
}

#[test]
fn dependency_range_is_rejected() {
    let yaml = r#"
metadata:
  iri: skill://x
  name: x
  version: 1.0.0
spec:
  capabilities: ["none"]
  permissions: ["none"]
  dependencies:
    - iri: skill://y
      version: ^1.0.0
  input_schema: {"type":"object"}
  output_schema: {"type":"object"}
package:
  schema: agentos.dev/skill-package/v2
  side_effect_level: none
  visibility: tenant
"#;
    let err = SkillPackageDocument::parse(yaml).unwrap_err();
    assert!(err.contains("exact SemVer"), "{err}");
}

#[test]
fn parent_dir_in_entrypoint_is_rejected() {
    let yaml = r#"
package:
  schema: agentos.dev/skill-package/v1
  side_effect_level: read
  visibility: tenant
  entrypoint: ../SKILL.md
"#;
    let err = SkillPackageDocument::parse(yaml).unwrap_err();
    assert!(err.contains(".."), "{err}");
}
