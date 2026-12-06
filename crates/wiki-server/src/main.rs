#![allow(non_snake_case)]

mod browser;
mod client;
mod export;
mod settings;
mod web;

use std::{
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
};

use anyhow::{Context, Result, bail};
use wiki_storage::WikiStore;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let Some(data_dir) = data_directory()? else {
        return Ok(());
    };
    let port = settings::read(&data_dir).port;
    let store = tokio::task::spawn_blocking(move || WikiStore::open(&data_dir)).await??;
    let address = (Ipv4Addr::LOCALHOST, port);
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {}:{}", address.0, address.1))?;
    eprintln!(
        "PersonalWiki is listening on http://{}:{}",
        address.0, address.1
    );
    axum::serve(
        listener,
        web::router(store)?.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            eprintln!("Could not register shutdown handler: {error}");
            std::future::pending::<()>().await;
        }
    })
    .await?;
    Ok(())
}

fn data_directory() -> Result<Option<PathBuf>> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(|arg| arg.to_str()) {
        Some("-h" | "--help") => {
            println!("PersonalWiki [--data-dir PATH]");
            Ok(None)
        }
        Some("--data-dir") => {
            let path = args
                .next()
                .filter(|path| !path.is_empty())
                .context("Missing data directory")?;
            if args.next().is_some() {
                bail!("Unexpected argument. Run PersonalWiki --help.");
            }
            Ok(Some(PathBuf::from(path)))
        }
        None => Ok(Some(
            std::env::current_exe()?
                .parent()
                .context("Executable has no directory")?
                .to_owned(),
        )),
        Some(_) => bail!("Unexpected argument. Run PersonalWiki --help."),
    }
}
