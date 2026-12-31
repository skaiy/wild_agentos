//! Skill package CLI: `skill test`, `skill pack`, `skill verify`, `skill migrate`,
//! `skill trust-init`, and `skill sign-defaults`.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use wild_agent_os_core::skill_package::{
    migrate_skill_dir, pack_skill_dir, test_skill_dir, verify_skill_dir, VerifyOptions,
};
use wild_agent_os_core::tools::skill_registry::SkillRegistry;

fn main() -> ExitCode {
    match run(env::args().skip(1).collect()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Vec<String>) -> Result<(), String> {
    let mut args = args.into_iter();
    let Some(command) = args.next() else {
        return Err(usage());
    };
    match command.as_str() {
        "test" => {
            let dir = required_dir(args.next())?;
            let report = test_skill_dir(&dir)?;
            print_report("test", &report);
            Ok(())
        }
        "pack" => {
            let dir = required_dir(args.next())?;
            let lock = pack_skill_dir(&dir)?;
            println!(
                "packed {} files; content_sha256={}",
                lock.files.len(),
                lock.content_sha256
            );
            Ok(())
        }
        "verify" => {
            let mut trusted_keys = Vec::new();
            let mut require_signature = false;
            let mut dir = None;
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--trusted-key" => {
                        trusted_keys.push(args.next().ok_or_else(|| {
                            "--trusted-key requires a base64 public key".to_string()
                        })?)
                    }
                    "--require-signature" => require_signature = true,
                    other if dir.is_none() && !other.starts_with('-') => {
                        dir = Some(PathBuf::from(other));
                    }
                    other => return Err(format!("unknown argument: {other}\n{}", usage())),
                }
            }
            let dir = dir.ok_or_else(usage)?;
            let report = verify_skill_dir(
                &dir,
                &VerifyOptions {
                    trusted_keys,
                    require_signature,
                    require_lockfile: false,
                },
            )?;
            print_report("verify", &report);
            Ok(())
        }
        "migrate" => {
            let dir = required_dir(args.next())?;
            let doc = migrate_skill_dir(&dir)?;
            println!(
                "migrated {} to {} ({})",
                dir.display(),
                doc.schema,
                doc.version
            );
            Ok(())
        }
        "trust-init" => trust_init(args.next()),
        "sign-defaults" => {
            let key_path = args
                .next()
                .ok_or_else(|| "sign-defaults requires a private key path".to_string())?;
            sign_defaults(&PathBuf::from(key_path))
        }
        "--help" | "-h" | "help" => {
            println!("{}", usage());
            Ok(())
        }
        other => Err(format!("unknown command `{other}`\n{}", usage())),
    }
}

fn required_dir(arg: Option<String>) -> Result<PathBuf, String> {
    arg.map(PathBuf::from)
        .ok_or_else(|| format!("missing package directory\n{}", usage()))
}

fn print_report(action: &str, report: &wild_agent_os_core::skill_package::InspectReport) {
    println!(
        "{action} ok: {}@{} schema={}",
        if report.name.is_empty() {
            report.iri.as_str()
        } else {
            report.name.as_str()
        },
        report.version,
        report.schema
    );
    if let Some(hash) = &report.content_sha256 {
        println!("content_sha256={hash}");
    }
    println!("signature={}", report.signature_status);
    for warning in &report.warnings {
        println!("warning: {warning}");
    }
}

fn trust_init(dir: Option<String>) -> Result<(), String> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use ed25519_dalek::SigningKey;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let dir = PathBuf::from(dir.unwrap_or_else(|| "data/skill-trust".into()));
    fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    let key_path = dir.join("publisher.key");
    let pub_path = dir.join("publisher.pub");
    if key_path.exists() {
        return Err(format!(
            "{} already exists; refusing to overwrite a private key",
            key_path.display()
        ));
    }
    let mut seed = [0u8; 32];
    {
        use std::io::Read;
        let mut rng = fs::File::open("/dev/urandom")
            .map_err(|e| format!("cannot open OS random source: {e}"))?;
        rng.read_exact(&mut seed)
            .map_err(|e| format!("cannot read OS random source: {e}"))?;
    }
    let signing_key = SigningKey::from_bytes(&seed);
    seed.fill(0);
    let private_b64 = B64.encode(signing_key.to_bytes());
    let public_b64 = B64.encode(signing_key.verifying_key().to_bytes());
    fs::write(&key_path, format!("{private_b64}\n"))
        .map_err(|e| format!("cannot write private key: {e}"))?;
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))
        .map_err(|e| format!("cannot set private key mode 600: {e}"))?;
    fs::write(&pub_path, format!("{public_b64}\n"))
        .map_err(|e| format!("cannot write public key: {e}"))?;
    println!("public_key={public_b64}");
    println!("private_key_path={}", key_path.display());
    println!(
        "Add the public key to AGENTOS_SKILL_TRUSTED_KEYS or AGENTOS_SKILL_TRUSTED_KEYS_FILE."
    );
    println!("Never commit the private key.");
    Ok(())
}

fn sign_defaults(key_path: &PathBuf) -> Result<(), String> {
    let private =
        std::fs::read_to_string(key_path).map_err(|e| format!("cannot read private key: {e}"))?;
    let mut out = serde_json::Map::new();
    for mut skill in SkillRegistry::unsigned_default_skills() {
        let signature = SkillRegistry::sign_skill(&mut skill, private.trim())?;
        out.insert(skill.skill_iri, serde_json::Value::String(signature));
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::Value::Object(out)).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn usage() -> String {
    "Usage:\n  skill test <dir>\n  skill pack <dir>\n  skill verify <dir> [--trusted-key <base64>] [--require-signature]\n  skill migrate <dir>\n  skill trust-init [dir]\n  skill sign-defaults <private-key-path>".into()
}
