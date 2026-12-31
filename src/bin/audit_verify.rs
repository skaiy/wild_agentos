use std::path::PathBuf;

use wild_agent_os_core::audit::verify_data_root;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut data_root = None;
    let mut json = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-root" => {
                data_root = Some(PathBuf::from(
                    args.next().ok_or("--data-root requires a path")?,
                ));
            }
            "--json" => json = true,
            "--help" | "-h" => {
                println!(
                    "Usage: audit-verify --data-root <PATH> [--json]\n\
                     \n\
                     Recompute the append-only audit hash chain and every sealed\n\
                     source log. Detects edits, deletions, and reordering.\n\
                     Optional signatures use AGENTOS_AUDIT_SIGNING_KEY from the\n\
                     environment. The key is never printed."
                );
                return Ok(());
            }
            _ => return Err(format!("unknown argument: {arg} (try --help)").into()),
        }
    }

    let data_root = data_root.ok_or("--data-root is required")?;
    let report = verify_data_root(&data_root);
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else if report.ok {
        println!(
            "audit chain ok: {} entries (signed: {})",
            report.entries, report.signed
        );
    } else {
        eprintln!(
            "audit chain failed: {}",
            report.error.as_deref().unwrap_or("unknown error")
        );
    }
    if report.ok {
        Ok(())
    } else {
        std::process::exit(2);
    }
}
