use std::{
    fs::{self, File},
    io::{Cursor, Write},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
};

use anyhow::{Context, Result, ensure};
use chrono::Local;
use eframe::egui::{ColorImage, Context as EguiContext, TextureHandle, TextureOptions, vec2};
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, RgbaImage};
use lru::LruCache;

use crate::{
    api::{ClientApi, external_url},
    render::ImageState,
};

const MAX_DECODED_PIXELS: u64 = 32 * 1024 * 1024;
const MAX_DISPLAY_DIMENSION: u32 = 2_048;
const MAX_CLIPBOARD_DIMENSION: u32 = 4_096;
const TEXTURE_BUDGET: usize = 48 * 1024 * 1024;
const IMAGE_QUEUE: usize = 8;

pub enum AttachmentInput {
    Files(Vec<PathBuf>),
    Bitmap(arboard::ImageData<'static>),
}

pub struct Attachment {
    pub relative: String,
}

impl Attachment {
    pub fn markdown(&self) -> String {
        format!("![[{}]]", self.relative)
    }
}

pub fn clipboard_attachment() -> Result<Option<AttachmentInput>> {
    #[cfg(windows)]
    if clipboard_win::is_format_avail(clipboard_win::formats::CF_HDROP) {
        let paths =
            clipboard_win::get_clipboard::<Vec<PathBuf>, _>(clipboard_win::formats::FileList)
                .context("클립보드에서 파일 경로를 읽지 못했습니다.")?;
        let supported: Vec<_> = paths
            .into_iter()
            .filter(|path| supported_extension(path).is_some())
            .collect();
        if !supported.is_empty() {
            return Ok(Some(AttachmentInput::Files(supported)));
        }
    }
    let mut clipboard = arboard::Clipboard::new().context("클립보드를 열 수 없습니다.")?;
    match clipboard.get_image() {
        Ok(image) => Ok(Some(AttachmentInput::Bitmap(image))),
        Err(arboard::Error::ContentNotAvailable) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub fn dropped_files(paths: Vec<PathBuf>) -> Option<AttachmentInput> {
    let files: Vec<_> = paths
        .into_iter()
        .filter(|path| supported_extension(path).is_some())
        .collect();
    (!files.is_empty()).then_some(AttachmentInput::Files(files))
}

fn supported_extension(path: &Path) -> Option<String> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    matches!(
        extension.as_str(),
        "png" | "jpg" | "jpeg" | "gif" | "bmp" | "webp"
    )
    .then_some(extension)
}

pub struct AttachmentBatch {
    pub saved: Vec<Attachment>,
    pub errors: Vec<String>,
}

pub fn write_attachments(root: &Path, input: AttachmentInput) -> Result<AttachmentBatch> {
    let now = Local::now();
    let day = now.format("%Y%m%d").to_string();
    let time = now.format("%H%M%S%3f").to_string();
    let directory = root.join(&day);
    fs::create_dir_all(&directory).context("실행 파일 옆에 첨부 폴더를 만들지 못했습니다.")?;
    let mut batch = AttachmentBatch {
        saved: Vec::new(),
        errors: Vec::new(),
    };
    match input {
        AttachmentInput::Files(files) => {
            for path in files {
                let saved = (|| {
                    let extension =
                        supported_extension(&path).context("지원하지 않는 이미지 형식입니다.")?;
                    let mut source = File::open(&path)?;
                    save_attachment(
                        &directory,
                        &day,
                        &format!("drop-{time}-"),
                        &extension,
                        |temporary| {
                            std::io::copy(&mut source, temporary)?;
                            Ok(())
                        },
                    )
                })();
                match saved {
                    Ok(attachment) => batch.saved.push(attachment),
                    Err(error) => batch.errors.push(format!("{} · {error:#}", path.display())),
                }
            }
        }
        AttachmentInput::Bitmap(data) => {
            let width = u32::try_from(data.width).context("클립보드 이미지가 너무 큽니다.")?;
            let height = u32::try_from(data.height).context("클립보드 이미지가 너무 큽니다.")?;
            let pixels = RgbaImage::from_raw(width, height, data.bytes.into_owned())
                .context("클립보드 이미지 데이터가 올바르지 않습니다.")?;
            ensure!(
                width > 0 && height > 0,
                "클립보드 이미지 크기가 올바르지 않습니다."
            );
            let image = DynamicImage::ImageRgba8(pixels);
            let pixels = if width > MAX_CLIPBOARD_DIMENSION || height > MAX_CLIPBOARD_DIMENSION {
                image
                    .thumbnail(MAX_CLIPBOARD_DIMENSION, MAX_CLIPBOARD_DIMENSION)
                    .into_rgba8()
            } else {
                image.into_rgba8()
            };
            let prefix = format!("clipboard-{time}-");
            let encoder =
                webp::Encoder::from_rgba(pixels.as_raw(), pixels.width(), pixels.height());
            let attachment = if let Ok(bytes) = encoder.encode_simple(false, 90.0) {
                save_attachment(&directory, &day, &prefix, "webp", |temporary| {
                    temporary.write_all(&bytes)?;
                    Ok(())
                })?
            } else {
                save_attachment(&directory, &day, &prefix, "png", |temporary| {
                    DynamicImage::ImageRgba8(pixels).write_to(temporary, ImageFormat::Png)?;
                    Ok(())
                })?
            };
            batch.saved.push(attachment);
        }
    }
    Ok(batch)
}

fn save_attachment(
    directory: &Path,
    day: &str,
    prefix: &str,
    extension: &str,
    write: impl FnOnce(&mut File) -> Result<()>,
) -> Result<Attachment> {
    let mut temporary = tempfile::Builder::new()
        .prefix(prefix)
        .suffix(".part")
        .tempfile_in(directory)?;
    let stem = temporary
        .path()
        .file_stem()
        .and_then(|stem| stem.to_str())
        .context("첨부 파일 이름을 만들 수 없습니다.")?;
    let name = format!("{stem}.{extension}");
    write(temporary.as_file_mut())?;
    temporary.as_file_mut().sync_all()?;
    temporary.persist_noclobber(directory.join(&name))?;
    Ok(Attachment {
        relative: format!("{day}/{name}"),
    })
}

pub fn referenced(content: &str, attachments: &[Attachment]) -> Vec<String> {
    attachments
        .iter()
        .filter(|attachment| {
            let needle = format!("![[{}", attachment.relative);
            content.match_indices(&needle).any(|(index, prefix)| {
                let tail = content[index + prefix.len()..].trim_start();
                tail.starts_with("]]") || tail.starts_with(['|', ','])
            })
        })
        .map(|attachment| attachment.relative.clone())
        .collect()
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ImageKey {
    port: u16,
    source: String,
    generation: u64,
}

enum Cached {
    Pending,
    Failed,
    Ready { texture: TextureHandle, cost: usize },
}

impl Cached {
    fn cost(&self) -> usize {
        match self {
            Self::Ready { cost, .. } => *cost,
            _ => 0,
        }
    }
}

pub struct Images {
    port: u16,
    generation: Arc<AtomicU64>,
    requests: mpsc::SyncSender<ImageKey>,
    results: mpsc::Receiver<(ImageKey, Option<ColorImage>)>,
    textures: LruCache<ImageKey, Cached>,
    image_bytes: usize,
}

impl Images {
    pub fn new(context: &EguiContext, port: u16) -> Result<Self> {
        let (requests, queue) = mpsc::sync_channel::<ImageKey>(IMAGE_QUEUE);
        let (completed, results) = mpsc::sync_channel(4);
        let queue = Arc::new(Mutex::new(queue));
        let generation = Arc::new(AtomicU64::new(0));
        for index in 0..2 {
            let queue = queue.clone();
            let completed = completed.clone();
            let context = context.clone();
            let generation = generation.clone();
            std::thread::Builder::new()
                .name(format!("wiki-image-{index}"))
                .spawn(move || {
                    let mut api = None;
                    loop {
                        let job = queue.lock().ok().and_then(|queue| queue.recv().ok());
                        let Some(job) = job else { break };
                        if job.generation != generation.load(Ordering::Relaxed) {
                            continue;
                        }
                        if api.as_ref().is_none_or(|(port, _)| *port != job.port) {
                            api = ClientApi::new(job.port)
                                .ok()
                                .map(|client| (job.port, client));
                        }
                        let image = api.as_ref().and_then(|(_, client)| {
                            let bytes = if job.source.starts_with("/img/")
                                || job.source.starts_with("img/")
                            {
                                client.image(&job.source)
                            } else {
                                client.remote_image(&job.source)
                            }
                            .ok()?;
                            decode(&bytes).ok()
                        });
                        if completed.send((job, image)).is_err() {
                            break;
                        }
                        context.request_repaint();
                    }
                })?;
        }
        Ok(Self {
            port,
            generation,
            requests,
            results,
            textures: LruCache::new(NonZeroUsize::new(64).expect("positive cache capacity")),
            image_bytes: 0,
        })
    }

    pub fn change_port(&mut self, port: u16) {
        self.port = port;
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.textures.clear();
        self.image_bytes = 0;
    }

    pub fn update(&mut self, context: &EguiContext) {
        while let Ok((key, result)) = self.results.try_recv() {
            if key.generation != self.generation.load(Ordering::Relaxed)
                || !self.textures.contains(&key)
            {
                continue;
            }
            let item = match result {
                Some(image) => {
                    let cost = image.pixels.len() * std::mem::size_of::<eframe::egui::Color32>();
                    let texture =
                        context.load_texture(key.source.clone(), image, TextureOptions::LINEAR);
                    Cached::Ready { texture, cost }
                }
                None => Cached::Failed,
            };
            self.insert(key, item);
        }
    }

    fn insert(&mut self, key: ImageKey, item: Cached) {
        self.image_bytes += item.cost();
        if let Some((_, removed)) = self.textures.push(key, item) {
            self.image_bytes -= removed.cost();
        }
        while self.image_bytes > TEXTURE_BUDGET {
            let Some((_, removed)) = self.textures.pop_lru() else {
                break;
            };
            self.image_bytes -= removed.cost();
        }
    }

    pub fn lookup(&mut self, source: &str) -> ImageState {
        let source = source.trim();
        let source = if source.starts_with("/img/") || source.starts_with("img/") {
            source.to_owned()
        } else if let Some(url) = external_url(source) {
            url
        } else {
            return ImageState::Failed;
        };
        let key = ImageKey {
            port: self.port,
            source,
            generation: self.generation.load(Ordering::Relaxed),
        };
        match self.textures.get(&key) {
            Some(Cached::Ready { texture, .. }) => {
                let [w, h] = texture.size();
                ImageState::Ready(texture.id(), vec2(w as f32, h as f32))
            }
            Some(Cached::Pending) => ImageState::Loading,
            Some(Cached::Failed) => ImageState::Failed,
            None => {
                match self.requests.try_send(key.clone()) {
                    Ok(()) => self.insert(key, Cached::Pending),
                    Err(mpsc::TrySendError::Full(_)) => {}
                    Err(mpsc::TrySendError::Disconnected(_)) => return ImageState::Failed,
                }
                ImageState::Loading
            }
        }
    }
}

fn decode(bytes: &[u8]) -> Result<ColorImage> {
    let mut reader = ImageReader::new(Cursor::new(bytes)).with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(16_384);
    limits.max_image_height = Some(16_384);
    limits.max_alloc = Some(160 * 1024 * 1024);
    reader.limits(limits);
    let decoder = reader.into_decoder()?;
    let (width, height) = decoder.dimensions();
    ensure!(
        u64::from(width) * u64::from(height) <= MAX_DECODED_PIXELS,
        "이미지 해상도가 너무 큽니다."
    );
    let pixels = DynamicImage::from_decoder(decoder)?;
    let pixels = if width > MAX_DISPLAY_DIMENSION || height > MAX_DISPLAY_DIMENSION {
        pixels
            .thumbnail(MAX_DISPLAY_DIMENSION, MAX_DISPLAY_DIMENSION)
            .into_rgba8()
    } else {
        pixels.into_rgba8()
    };
    Ok(ColorImage::from_rgba_unmultiplied(
        [pixels.width() as usize, pixels.height() as usize],
        pixels.as_raw(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropped_webp_keeps_original_bytes_and_only_referenced_files_are_listed() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("첨부.webp");
        fs::write(&source, b"original bytes").unwrap();
        let batch = write_attachments(dir.path(), AttachmentInput::Files(vec![source])).unwrap();
        assert!(batch.errors.is_empty());
        let item = &batch.saved[0];
        assert_eq!(
            fs::read(dir.path().join(&item.relative)).unwrap(),
            b"original bytes"
        );
        assert_eq!(
            referenced(&item.markdown(), &batch.saved),
            [item.relative.clone()]
        );
        assert!(referenced(&format!("![[{}.other]]", item.relative), &batch.saved).is_empty());
    }

    #[test]
    fn bitmap_becomes_a_decodable_webp() {
        let dir = tempfile::tempdir().unwrap();
        let source = arboard::ImageData {
            width: 16,
            height: 10,
            bytes: std::borrow::Cow::Owned(vec![127; 16 * 10 * 4]),
        };
        let batch = write_attachments(dir.path(), AttachmentInput::Bitmap(source)).unwrap();
        assert!(batch.saved[0].relative.ends_with(".webp"));
        let pixels = fs::read(dir.path().join(&batch.saved[0].relative)).unwrap();
        assert_eq!(decode(&pixels).unwrap().size, [16, 10]);
    }
}
