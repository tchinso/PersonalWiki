use std::path::PathBuf;

use anyhow::{Result, ensure};

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("[ERROR] failed to rebuild databases: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let data_dir = match args.next() {
        Some(flag) if flag == "--data-dir" => PathBuf::from(
            args.next()
                .ok_or_else(|| anyhow::anyhow!("--data-dir requires a path"))?,
        ),
        Some(flag) if flag == "--help" || flag == "-h" => {
            println!("PersonalWiki DB fixer\n\nUsage: PersonalWikiDBFix [--data-dir PATH]");
            return Ok(());
        }
        Some(other) => anyhow::bail!("unknown argument {}", other.to_string_lossy()),
        None => match std::env::var_os("PERSONALWIKI_DATA_DIR") {
            Some(path) => PathBuf::from(path),
            None => std::env::current_exe()?.parent().unwrap().to_path_buf(),
        },
    };
    ensure!(args.next().is_none(), "unexpected argument");
    println!("PersonalWiki DB fixer");
    println!("Data directory: {}", data_dir.display());
    println!("Doc directory: {}", data_dir.join("doc").display());
    println!("Main DB: {}", data_dir.join("wiki.db").display());
    println!("FTS DB: {}", data_dir.join("wiki_fts.db").display());
    println!("Token DB: {}", data_dir.join("wiki_token.db").display());
    let rebuilt = wiki_storage::rebuild_databases(&data_dir)?;
    println!("[OK] previous DB backup: {}", rebuilt.backup_dir.display());
    println!(
        "[OK] recreated databases from /doc: imported={}, skipped={}",
        rebuilt.imported, rebuilt.skipped
    );
    println!("[OK] recreated token DB: terms={}", rebuilt.token_terms);
    println!("[OK] sidecar JSON now includes normalized backlink reference cache.");
    Ok(())
}
