//! Add SemVer, capability, schema, and lockfile fields to Skill packages.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use wild_agent_os_core::skill_package::migrate_tree;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let mut args = env::args().skip(1);
    let Some(path) = args.next() else {
        return Err(
            "Usage: skill-migrate <skill-dir-or-parent>\nAdds v2 manifest fields and writes skill.lock.json."
                .into(),
        );
    };
    if args.next().is_some() {
        return Err("skill-migrate accepts exactly one path".into());
    }
    let migrated = migrate_tree(&PathBuf::from(path))?;
    if migrated.is_empty() {
        return Err("no skill.yaml packages found".into());
    }
    for item in migrated {
        println!("migrated {item}");
    }
    Ok(())
}
