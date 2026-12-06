#![cfg_attr(
    all(target_os = "windows", not(debug_assertions)),
    windows_subsystem = "windows"
)]

mod api;
mod app;
mod assets;
mod render;
mod settings;
mod worker;

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use eframe::egui;

fn main() {
    if let Err(error) = run() {
        eprintln!("{error:#}");
        app::startup_error(&format!("{error:#}"));
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let Some(options) = read_args()? else {
        return Ok(());
    };
    let settings_path = options
        .settings_path
        .unwrap_or_else(settings::settings_path);
    let settings = settings::Settings::load(&settings_path);
    let icon = image::load_from_memory_with_format(
        include_bytes!("../../../img/icon.ico"),
        image::ImageFormat::Ico,
    )?
    .into_rgba8();
    let (width, height) = icon.dimensions();
    let viewport = egui::ViewportBuilder::default()
        .with_inner_size([1120.0, 720.0])
        .with_min_inner_size([840.0, 560.0])
        .with_icon(egui::IconData {
            rgba: icon.into_raw(),
            width,
            height,
        });
    let native = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "PersonalWikiClient",
        native,
        Box::new(move |cc| {
            Ok(Box::new(app::ClientApp::new(
                cc,
                settings_path,
                settings,
                options.port,
            )?))
        }),
    )
    .map_err(|error| anyhow::anyhow!("PersonalWikiClient 창을 열지 못했습니다. {error}"))
}

#[derive(Default)]
struct Options {
    settings_path: Option<PathBuf>,
    port: Option<u16>,
}

fn read_args() -> Result<Option<Options>> {
    let mut options = Options::default();
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--port") => {
                let port = args
                    .next()
                    .and_then(|value| value.to_str()?.parse().ok())
                    .filter(|port: &u16| *port > 0)
                    .context("포트는 1부터 65535까지 입력해 주세요.")?;
                options.port = Some(port);
            }
            Some("--settings") => {
                options.settings_path = Some(
                    args.next()
                        .filter(|path| !path.is_empty())
                        .context("--settings에 설정 파일 경로가 필요합니다.")?
                        .into(),
                );
            }
            Some("--help" | "-h") => {
                println!("PersonalWikiClient [--port LOCAL_PORT] [--settings PATH]");
                return Ok(None);
            }
            _ => bail!("알 수 없는 옵션입니다. 명령줄 옵션은 --help에서 확인할 수 있습니다."),
        }
    }
    Ok(Some(options))
}
