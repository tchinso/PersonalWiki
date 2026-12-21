#![allow(non_snake_case)]

mod browser;
mod client;
mod export;
mod settings;
mod web;

use std::{
    ffi::OsStr,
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
    let router = web::router(store)?;
    let port = listener.local_addr()?.port();
    let url = format!("http://localhost:{port}/");
    eprintln!("PersonalWiki is listening on {url}");
    let browser_url = browser_url(&url, std::env::var_os("PERSONALWIKI_NO_BROWSER").as_deref())
        .map(str::to_owned);
    let service = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            eprintln!("Could not register shutdown handler: {error}");
            std::future::pending::<()>().await;
        }
    });
    if let Some(url) = browser_url {
        tokio::task::spawn_blocking(move || {
            if let Err(error) = webbrowser::open(&url) {
                eprintln!(
                    "Could not open the default browser for {url}: {error}. Open {url} manually."
                );
            }
        });
    }
    service.await?;
    Ok(())
}

fn browser_url<'a>(url: &'a str, suppressed: Option<&OsStr>) -> Option<&'a str> {
    if suppressed == Some(OsStr::new("1")) {
        None
    } else {
        Some(url)
    }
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
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn localhost_url_opens_unless_automation_suppresses_it() {
        assert_eq!(
            browser_url("http://localhost:6885/", None),
            Some("http://localhost:6885/")
        );
        assert_eq!(
            browser_url("http://localhost:7123/", None),
            Some("http://localhost:7123/")
        );
        assert_eq!(
            browser_url("http://localhost:6885/", Some(OsStr::new("1"))),
            None
        );
    }
}
