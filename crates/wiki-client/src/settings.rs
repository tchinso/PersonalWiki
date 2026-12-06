use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use eframe::egui::{self, FontData, FontDefinitions, FontFamily};
use fontdb::{Database, Family, Query, Weight};
use serde::{Deserialize, Serialize};

pub const DEFAULT_PORT: u16 = 6885;
const DEFAULT_FONT: &str = "Noto Sans KR";

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Settings {
    pub server_port: u16,
    pub font_family: String,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct StoredSettings {
    server_port: Option<i64>,
    font_family: Option<String>,
}

impl Settings {
    pub fn load(path: &Path) -> Self {
        let stored: StoredSettings = fs::read(path)
            .ok()
            .and_then(|bytes| {
                serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes)).ok()
            })
            .unwrap_or_default();
        Self {
            server_port: stored
                .server_port
                .and_then(|port| u16::try_from(port).ok())
                .filter(|port| *port > 0)
                .unwrap_or(DEFAULT_PORT),
            font_family: normalized_font(stored.font_family.as_deref().unwrap_or("")),
        }
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let directory = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(directory).context("클라이언트 설정 폴더를 만들지 못했습니다.")?;
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        serde_json::to_writer_pretty(&mut file, self)?;
        file.write_all(b"\n")?;
        file.as_file().sync_all()?;
        file.persist(path)
            .context("클라이언트 설정을 저장하지 못했습니다.")?;
        Ok(())
    }
}

pub fn normalized_font(value: &str) -> String {
    let font = value.trim();
    if font.is_empty() || font.encode_utf16().count() > 128 || font.chars().any(char::is_control) {
        DEFAULT_FONT.to_owned()
    } else {
        font.to_owned()
    }
}

pub fn settings_path() -> PathBuf {
    std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join("PersonalWikiClient")
        .join("settings.json")
}

pub struct InstalledFonts {
    database: Database,
    faces: HashMap<(fontdb::ID, u16), Option<Arc<FontData>>>,
    pub names: Vec<String>,
}

impl InstalledFonts {
    pub fn new() -> Self {
        let mut database = Database::new();
        database.load_system_fonts();
        let mut names = database
            .faces()
            .filter_map(|face| face.families.first().map(|(name, _)| name.clone()))
            .collect::<Vec<_>>();
        names.sort_by_cached_key(|name| name.to_lowercase());
        names.dedup_by(|left, right| left.eq_ignore_ascii_case(right));
        Self {
            database,
            faces: HashMap::new(),
            names,
        }
    }

    pub fn set(&mut self, context: &egui::Context, family: &str) {
        let mut fonts = FontDefinitions::default();
        let fallback_families = [
            "Malgun Gothic",
            "맑은 고딕",
            "Yu Gothic",
            "Microsoft YaHei",
            "Segoe UI Symbol",
        ];
        let normal = [family, "Segoe UI"].into_iter().chain(fallback_families);
        let bold = [family, "Segoe UI", "Malgun Gothic", "Yu Gothic"].into_iter();
        let mono = ["Cascadia Code", "Consolas"]
            .into_iter()
            .chain(fallback_families);
        let normal = self.family_list(&mut fonts, normal, Weight::NORMAL);
        let mut bold = self.family_list(&mut fonts, bold, Weight::BOLD);
        let mono = self.family_list(&mut fonts, mono, Weight::NORMAL);
        self.faces.retain(|(id, weight), _| {
            fonts
                .font_data
                .contains_key(&format!("system-{id}-{weight}"))
        });
        for font in &normal {
            if !bold.contains(font) {
                bold.push(font.clone());
            }
        }
        if let Some(bundled) = fonts.families.get(&FontFamily::Proportional) {
            bold.extend(bundled.iter().cloned());
        }
        fonts
            .families
            .entry(FontFamily::Proportional)
            .or_default()
            .splice(..0, normal);
        fonts
            .families
            .entry(FontFamily::Monospace)
            .or_default()
            .splice(..0, mono);
        fonts
            .families
            .insert(FontFamily::Name("wiki-bold".into()), bold);
        context.set_fonts(fonts);
    }

    fn family_list<'a>(
        &mut self,
        fonts: &mut FontDefinitions,
        names: impl Iterator<Item = &'a str>,
        weight: Weight,
    ) -> Vec<String> {
        let mut keys = Vec::new();
        for name in names {
            let Some(id) = self.database.query(&Query {
                families: &[Family::Name(name)],
                weight,
                ..Default::default()
            }) else {
                continue;
            };
            let key = format!("system-{id}-{}", weight.0);
            let data = self.faces.entry((id, weight.0)).or_insert_with(|| {
                self.database.with_face_data(id, |bytes, index| {
                    let mut face = FontData::from_owned(bytes.to_vec());
                    face.index = index;
                    face.tweak.coords.push(b"wght", f32::from(weight.0));
                    Arc::new(face)
                })
            });
            if let Some(data) = data
                && !keys.contains(&key)
            {
                fonts.font_data.insert(key.clone(), data.clone());
                keys.push(key);
            }
        }
        keys
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csharp_settings_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        fs::write(&path, r#"{"ServerPort":7444, "FontFamily":"맑은 고딕"}"#).unwrap();
        let loaded = Settings::load(&path);
        assert_eq!(loaded.server_port, 7444);
        assert_eq!(loaded.font_family, "맑은 고딕");
        let updated = Settings {
            server_port: 6885,
            font_family: "Segoe UI".to_owned(),
        };
        updated.save(&path).unwrap();
        assert_eq!(Settings::load(&path), updated);
        assert!(
            fs::read_to_string(path)
                .unwrap()
                .contains("\"ServerPort\": 6885")
        );
    }

    #[test]
    fn invalid_font_preserves_the_port() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        fs::write(&path, r#"{"ServerPort":7444, "FontFamily":"a\nb"}"#).unwrap();
        let settings = Settings::load(&path);
        assert_eq!(settings.server_port, 7444);
        assert_eq!(settings.font_family, DEFAULT_FONT);
    }
}
