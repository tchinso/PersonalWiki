use std::{fs, io, path::Path};

use wiki_language::casefold;
use wiki_storage::{normalize_newlines, write_text_atomic};

const SETTINGS_FILE: &str = "wikisettings.cfg";
const DEFAULT_PORT: u16 = 6885;
const DEFAULT_FONT: &str = "system";

pub const FONTS: &[(&str, &str, &str)] = &[
    (
        "system",
        "시스템 기본 글꼴",
        r#"Inter, "Noto Sans KR", "Segoe UI", Roboto, sans-serif"#,
    ),
    (
        "pretendard",
        "Pretendard",
        r#"Pretendard, "Noto Sans KR", "Segoe UI", sans-serif"#,
    ),
    (
        "noto-sans-kr",
        "Noto Sans KR",
        r#""Noto Sans KR", "Segoe UI", Arial, sans-serif"#,
    ),
    (
        "malgun-gothic",
        "맑은 고딕",
        r#""Malgun Gothic", "맑은 고딕", "Segoe UI", sans-serif"#,
    ),
    (
        "nanum-gothic",
        "나눔고딕",
        r#""Nanum Gothic", "나눔고딕", "Malgun Gothic", sans-serif"#,
    ),
    (
        "serif",
        "명조 계열",
        r#""Noto Serif KR", "Batang", "바탕", Georgia, serif"#,
    ),
];

pub struct Settings {
    pub port: u16,
    pub browser_font: String,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT,
            browser_font: DEFAULT_FONT.to_owned(),
        }
    }
}

impl Settings {
    pub fn custom_name(&self) -> Option<&str> {
        self.browser_font.strip_prefix("custom:")
    }

    pub fn css(&self) -> String {
        if let Some(selected) = font_css(&self.browser_font) {
            return selected.to_owned();
        }
        let fallback = FONTS[0].2;
        self.custom_name().and_then(custom_name).map_or_else(
            || fallback.to_owned(),
            |name| format!("\"{name}\", {fallback}"),
        )
    }
}

pub fn port(value: &str) -> Option<u16> {
    let value = value.trim();
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse::<u16>().ok().filter(|value| *value > 0)
}

fn font_css(key: &str) -> Option<&'static str> {
    FONTS.iter().find(|font| font.0 == key).map(|font| font.2)
}

fn custom_name(value: &str) -> Option<String> {
    let name = value.split_whitespace().collect::<Vec<_>>().join(" ");
    (!name.is_empty()
        && name.chars().count() <= 80
        && name
            .chars()
            .all(|ch| ch.is_alphanumeric() || " _-.".contains(ch)))
    .then_some(name)
}

fn config_font(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let key = casefold(raw);
    if font_css(&key).is_some() {
        return Some(key);
    }
    let name = if key.starts_with("custom:") {
        raw.split_once(':')?.1
    } else {
        raw
    };
    custom_name(name).map(|name| format!("custom:{name}"))
}

pub fn form_font(key: &str, value: &str) -> Option<String> {
    if key == "custom" {
        return custom_name(value).map(|name| format!("custom:{name}"));
    }
    font_css(key).map(|_| key.to_owned())
}

fn setting_line(line: &str) -> Option<(String, &str)> {
    let line = line.trim();
    if line.starts_with(['#', ';']) {
        return None;
    }
    let (key, value) = line.split_once('=')?;
    Some((casefold(key.trim()), value.trim()))
}

fn apply_from_str(raw: &str) -> Settings {
    let mut settings = Settings::default();
    let mut found_port = false;
    let mut found_font = false;
    let normalized = normalize_newlines(raw.trim_start_matches('\u{feff}'));
    for (key, value) in normalized.lines().filter_map(setting_line) {
        match key.as_str() {
            "port" if !found_port => {
                if let Some(parsed) = port(value) {
                    settings.port = parsed;
                    found_port = true;
                }
            }
            "browser_font" if !found_font => {
                if let Some(parsed) = config_font(value) {
                    settings.browser_font = parsed;
                    found_font = true;
                }
            }
            _ => {}
        }
    }
    settings
}

pub fn read(dir: &Path) -> Settings {
    fs::read_to_string(dir.join(SETTINGS_FILE))
        .map(|raw| apply_from_str(&raw))
        .unwrap_or_default()
}

pub fn write(dir: &Path, settings: &Settings) -> anyhow::Result<()> {
    let path = dir.join(SETTINGS_FILE);
    let raw = match fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    let values = [
        ("port", settings.port.to_string()),
        (
            "browser_font",
            config_font(&settings.browser_font)
                .filter(|_| settings.port > 0)
                .ok_or_else(|| anyhow::anyhow!("Invalid wiki settings"))?,
        ),
    ];
    let normalized = normalize_newlines(raw.strip_prefix('\u{feff}').unwrap_or(&raw));
    let mut output = String::new();
    let mut seen = [false; 2];
    for line in normalized.lines() {
        if let Some((key, _)) = setting_line(line)
            && let Some(index) = values.iter().position(|(name, _)| *name == key)
        {
            if !seen[index] {
                output.push_str(&format!("{key}={}\n", values[index].1));
                seen[index] = true;
            }
            continue;
        }
        output.push_str(line);
        output.push('\n');
    }
    for ((key, value), seen) in values.into_iter().zip(seen) {
        if !seen {
            if !output.is_empty() && !output.ends_with("\n\n") {
                output.push('\n');
            }
            output.push_str(&format!("{key}={value}\n"));
        }
    }
    output.truncate(output.trim_end_matches('\n').len());
    output.push('\n');
    if raw.starts_with('\u{feff}') {
        output.insert(0, '\u{feff}');
    }
    write_text_atomic(&path, &output)?;
    Ok(())
}
