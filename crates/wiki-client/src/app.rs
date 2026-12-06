use std::{
    collections::HashSet,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Result;
use eframe::egui::{
    self, Button, Color32, FontId, Frame, Id, Key, Margin, RichText, ScrollArea, TextEdit, Ui,
};
use percent_encoding::percent_decode_str;

use crate::{
    api::{
        self, AstNode, DocumentPayload, DocumentSummary, SaveDocumentRequest, SaveDocumentResult,
        WikiDocument,
    },
    assets::{self, Attachment, AttachmentBatch, Images},
    render::{NativeRenderer, RenderAction},
    settings::{self, InstalledFonts, Settings},
    worker::{Job, Listing, Output, Worker},
};

const PAPER: Color32 = Color32::from_rgb(255, 250, 240);
const NAVIGATION: Color32 = Color32::from_rgb(247, 243, 232);
const EDITOR_ID: &str = "personalwiki-markdown-editor";
const DEBOUNCE: Duration = Duration::from_millis(300);

#[derive(Clone, Default)]
struct SaveOptions {
    ignore_tag_warning: bool,
    spelling_action: Option<String>,
}

enum Navigation {
    Open(String),
    New(String),
    Restore,
    Settings(Settings),
    Close,
}

enum Dialog {
    Settings {
        port: String,
        font: String,
        error: Option<String>,
    },
    Discard(Navigation),
    Delete,
    Tags {
        message: String,
        options: SaveOptions,
        suggestions: Vec<String>,
    },
    Spelling {
        message: String,
        samples: Vec<String>,
        options: SaveOptions,
    },
    Suggestions(Vec<String>),
    Message {
        title: &'static str,
        message: String,
    },
}

enum Pending {
    Connect,
    Listing,
    Open {
        preserve_scroll: bool,
        refresh_list: bool,
    },
    Saving(SaveOptions),
    Deleting,
    Download(Arc<AtomicBool>),
    Other,
}

struct Editor {
    slug: Option<String>,
    initial_title: String,
    title: String,
    tags: String,
    source: String,
    position: Option<(usize, usize)>,
    pending_caret: Option<usize>,
    focus_title: bool,
    attachments: Vec<Attachment>,
}

impl Editor {
    fn from_doc(doc: Option<&WikiDocument>, title: &str) -> Self {
        let (slug, title, tags, source) = doc.map_or_else(
            || (None, title.to_owned(), String::new(), String::new()),
            |doc| {
                (
                    Some(doc.slug.clone()),
                    doc.title.clone(),
                    doc.tags.join(", "),
                    doc.content.clone(),
                )
            },
        );
        Self {
            slug,
            initial_title: title.clone(),
            title,
            tags,
            source,
            position: None,
            pending_caret: None,
            focus_title: true,
            attachments: Vec::new(),
        }
    }

    fn dirty(&self, original: Option<&WikiDocument>) -> bool {
        if let Some(doc) = original.filter(|doc| Some(&doc.slug) == self.slug.as_ref()) {
            self.title != doc.title
                || self.tags != doc.tags.join(", ")
                || self.source != doc.content
        } else {
            self.title != self.initial_title || !self.tags.is_empty() || !self.source.is_empty()
        }
    }

    fn insert(&mut self, attachments: Vec<Attachment>) {
        if attachments.is_empty() {
            return;
        }
        let text = attachments
            .iter()
            .map(Attachment::markdown)
            .collect::<Vec<_>>()
            .join("\n");
        let length = self.source.chars().count();
        let (start, end) = self.position.unwrap_or((length, length));
        let start = start.min(length);
        let end = end.min(length);
        let offset = |index| {
            self.source
                .char_indices()
                .nth(index)
                .map_or(self.source.len(), |(offset, _)| offset)
        };
        self.source.replace_range(offset(start)..offset(end), &text);
        self.pending_caret = Some(start + text.chars().count());
        self.attachments.extend(attachments);
    }
}

pub struct ClientApp {
    settings_path: PathBuf,
    settings: Settings,
    port: u16,
    attachment_root: PathBuf,
    fonts: InstalledFonts,
    worker: Worker,
    images: Images,
    pending: Option<Pending>,
    connected: bool,
    status: String,
    listing: Listing,
    all: Vec<DocumentSummary>,
    filtered: Vec<DocumentSummary>,
    search: String,
    search_at: Option<Instant>,
    document: Option<DocumentPayload>,
    document_scroll_id: u64,
    renderer: NativeRenderer,
    editor: Option<Editor>,
    editor_serial: u64,
    paste_claimed: bool,
    preview: Option<Vec<AstNode>>,
    preview_renderer: NativeRenderer,
    dialog: Option<Dialog>,
    allow_close: bool,
    close_after_download: bool,
}

impl ClientApp {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        settings_path: PathBuf,
        settings: Settings,
        port_override: Option<u16>,
    ) -> Result<Self> {
        let port = port_override.unwrap_or(settings.server_port);
        let mut fonts = InstalledFonts::new();
        fonts.set(&cc.egui_ctx, &settings.font_family);
        set_style(&cc.egui_ctx);
        let attachment_root = std::env::current_exe()?
            .parent()
            .unwrap_or(std::path::Path::new("."))
            .to_owned();
        let mut app = Self {
            settings_path,
            settings,
            port,
            attachment_root,
            fonts,
            worker: Worker::new(&cc.egui_ctx)?,
            images: Images::new(&cc.egui_ctx, port)?,
            pending: None,
            connected: false,
            status: String::new(),
            listing: Listing::All,
            all: Vec::new(),
            filtered: Vec::new(),
            search: String::new(),
            search_at: None,
            document: None,
            document_scroll_id: 0,
            renderer: NativeRenderer::default(),
            editor: None,
            editor_serial: 0,
            paste_claimed: false,
            preview: None,
            preview_renderer: NativeRenderer::default(),
            dialog: None,
            allow_close: false,
            close_after_download: false,
        };
        app.submit(
            Job::Connect,
            Pending::Connect,
            "PersonalWiki에 연결하는 중…",
        );
        Ok(app)
    }

    fn busy(&self) -> bool {
        self.pending.is_some()
    }

    fn dirty(&self) -> bool {
        self.editor.as_ref().is_some_and(|editor| {
            editor.dirty(self.document.as_ref().map(|payload| &payload.document))
        })
    }

    fn submit(&mut self, job: Job, pending: Pending, status: &str) {
        if self.busy() {
            return;
        }
        match self.worker.submit(self.port, job) {
            Ok(()) => {
                self.pending = Some(pending);
                self.status = status.to_owned();
            }
            Err(error) => self.message("요청 실패", error.to_string()),
        }
    }

    fn message(&mut self, title: &'static str, message: String) {
        self.dialog = Some(Dialog::Message { title, message });
    }

    fn navigate(&mut self, context: &egui::Context, target: Navigation) {
        if self.busy() {
            return;
        }
        if self.dirty() {
            self.dialog = Some(Dialog::Discard(target));
        } else {
            self.apply_navigation(context, target);
        }
    }

    fn apply_navigation(&mut self, context: &egui::Context, target: Navigation) {
        if let Navigation::Settings(settings) = target {
            self.save_settings(context, settings);
            return;
        }
        self.end_editor(context);
        self.preview = None;
        match target {
            Navigation::New(title) => self.begin_editor(Editor::from_doc(None, &title)),
            Navigation::Open(slug) => self.open(slug, false, false),
            Navigation::Restore => self.status = "준비됨".into(),
            Navigation::Settings(_) => unreachable!("settings applied before switching document"),
            Navigation::Close => self.close(context),
        }
    }

    fn begin_editor(&mut self, editor: Editor) {
        self.editor_serial = self.editor_serial.wrapping_add(1);
        self.paste_claimed = false;
        self.editor = Some(editor);
    }

    fn end_editor(&mut self, context: &egui::Context) -> Option<Editor> {
        let editor = self.editor.take()?;
        let serial = self.editor_serial;
        context.data_mut(|data| {
            for id in [
                editor_id(serial),
                Id::new(("wiki-title", serial)),
                Id::new(("wiki-tags", serial)),
            ] {
                data.remove::<egui::text_edit::TextEditState>(id);
            }
        });
        Some(editor)
    }

    fn open(&mut self, slug: String, preserve_scroll: bool, refresh_list: bool) {
        self.submit(
            Job::Open(slug),
            Pending::Open {
                preserve_scroll,
                refresh_list,
            },
            "문서를 불러오는 중…",
        );
    }

    fn list(&mut self, listing: Listing) {
        self.submit(
            Job::List(listing),
            Pending::Listing,
            "문서 목록을 불러오는 중…",
        );
    }

    fn setup(&mut self) {
        self.dialog = Some(Dialog::Settings {
            port: self.port.to_string(),
            font: self.settings.font_family.clone(),
            error: None,
        });
    }

    fn save_settings(&mut self, context: &egui::Context, settings: Settings) {
        if let Err(error) = settings.save(&self.settings_path) {
            self.message("설정 저장 실패", format!("{error:#}"));
            return;
        }
        if settings.font_family != self.settings.font_family {
            self.fonts.set(context, &settings.font_family);
            self.renderer.invalidate_layout();
            self.preview_renderer.invalidate_layout();
        }
        let port_changed = self.port != settings.server_port;
        let reconnect = !self.connected || port_changed;
        self.settings = settings;
        if reconnect {
            if port_changed {
                self.end_editor(context);
                self.preview = None;
                self.preview_renderer.clear();
                self.paste_claimed = false;
            }
            self.port = self.settings.server_port;
            self.images.change_port(self.port);
            self.document = None;
            self.renderer.clear();
            self.all.clear();
            self.filtered.clear();
            self.search.clear();
            self.search_at = None;
            self.connected = false;
            self.submit(
                Job::Connect,
                Pending::Connect,
                "PersonalWiki에 연결하는 중…",
            );
        } else {
            self.status = "설정 저장 완료".into();
        }
    }

    fn save(&mut self, options: SaveOptions) {
        let Some(editor) = &self.editor else { return };
        if editor.title.trim().is_empty() {
            self.message("저장", "문서 제목을 입력해 주세요.".into());
            return;
        }
        let request = SaveDocumentRequest {
            title: editor.title.trim().to_owned(),
            content: editor.source.clone(),
            tags: parse_tags(&editor.tags),
            save_as_is: options.spelling_action.as_deref() == Some("save_as_is"),
            ignore_tag_warning: options.ignore_tag_warning,
            spellcheck_action: options.spelling_action.clone(),
        };
        self.submit(
            Job::Save {
                slug: editor.slug.clone(),
                request,
            },
            Pending::Saving(options),
            "저장 중…",
        );
    }

    fn response(&mut self, context: &egui::Context, output: Result<Output>) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        let output = match output {
            Ok(output) => output,
            Err(error) => {
                if matches!(&pending, Pending::Download(cancel) if cancel.load(Ordering::Relaxed)) {
                    self.status = "다운로드를 취소했습니다.".into();
                    return;
                }
                if matches!(pending, Pending::Connect) {
                    self.connected = false;
                } else {
                    self.message("요청 실패", format!("{error:#}"));
                }
                self.status = format!("{error:#}");
                return;
            }
        };
        self.status = "준비됨".into();
        match output {
            Output::Connected(entries) => {
                self.connected = true;
                self.set_listing(Listing::All, entries);
            }
            Output::Documents { listing, entries } => self.set_listing(listing, entries),
            Output::Opened(payload) => {
                let same_document = self
                    .document
                    .as_ref()
                    .is_some_and(|active| active.document.slug == payload.document.slug);
                let preserve_scroll = matches!(
                    pending,
                    Pending::Open {
                        preserve_scroll: true,
                        ..
                    }
                );
                if !same_document && !preserve_scroll {
                    self.document_scroll_id = self.document_scroll_id.wrapping_add(1);
                }
                self.document = Some(payload);
                self.renderer.clear();
                if matches!(
                    pending,
                    Pending::Open {
                        refresh_list: true,
                        ..
                    }
                ) {
                    self.list(Listing::All);
                }
            }
            Output::Saved(saved) => {
                if let Pending::Saving(options) = pending {
                    self.saved(context, saved, options);
                }
            }
            Output::Deleted => {
                self.document = None;
                self.renderer.clear();
                self.list(Listing::All);
            }
            Output::Previewed(ast) => {
                self.preview_renderer.clear();
                self.preview = Some(ast);
            }
            Output::Suggested(tags) => {
                if tags.is_empty() {
                    self.status = "추천할 태그가 없습니다.".into();
                } else {
                    self.dialog = Some(Dialog::Suggestions(tags));
                }
            }
            Output::Downloaded(path) => self.status = format!("저장했습니다 · {}", path.display()),
            Output::Attached(batch) => self.attached(batch),
        }
    }

    fn set_listing(&mut self, listing: Listing, mut entries: Vec<DocumentSummary>) {
        let description = match &listing {
            Listing::All => "문서".to_owned(),
            Listing::Search(_) => "검색 결과".to_owned(),
            Listing::Tag(tag) => format!("#{tag}"),
        };
        self.status = format!("{description} {}개", entries.len());
        if matches!(listing, Listing::All) {
            entries.sort_by_cached_key(|doc| caseless::default_case_fold_str(&doc.title));
            self.all = entries;
        } else {
            self.filtered = entries;
        }
        self.listing = listing;
    }

    fn attached(&mut self, batch: AttachmentBatch) {
        if let Some(editor) = &mut self.editor {
            editor.insert(batch.saved);
        }
        if !batch.errors.is_empty() {
            self.message("이미지 첨부", batch.errors.join("\n"));
        }
    }

    fn saved(&mut self, context: &egui::Context, saved: SaveDocumentResult, options: SaveOptions) {
        if saved.needs_tag_warning_decision {
            self.dialog = Some(Dialog::Tags {
                message: saved
                    .warning
                    .unwrap_or_else(|| "태그가 적습니다. 저장할까요?".into()),
                options,
                suggestions: saved.suggested_tags,
            });
            return;
        }
        if saved.needs_spellcheck_decision {
            let samples = saved
                .spellcheck_samples
                .into_iter()
                .map(|sample| format!("{} · {} → {}", sample.field, sample.wrong, sample.replace))
                .collect();
            self.dialog = Some(Dialog::Spelling {
                message: saved
                    .warning
                    .unwrap_or_else(|| "맞춤법 확인 항목이 있습니다.".into()),
                samples,
                options,
            });
            return;
        }
        if let Some(error) = saved.error.filter(|error| !error.trim().is_empty()) {
            if matches!(
                saved.error_code.as_deref(),
                Some("duplicate_title" | "title_required")
            ) && let Some(editor) = &mut self.editor
            {
                editor.focus_title = true;
            }
            self.message("저장할 수 없음", error);
            return;
        }
        let Some(doc) = saved.document else {
            self.message("저장", "서버가 저장 결과를 반환하지 않았습니다.".into());
            return;
        };
        let editing = self.end_editor(context);
        let preserve_scroll = editing.as_ref().is_some_and(|editor| editor.slug.is_some());
        let referenced = editing.map_or_else(Vec::new, |editor| {
            assets::referenced(&doc.content, &editor.attachments)
        });
        let mut notice = saved.title_warning.unwrap_or_default();
        if !referenced.is_empty() {
            if !notice.is_empty() {
                notice.push_str("\n\n");
            }
            notice.push_str(
                "아래 날짜 폴더의 첨부 파일을 PersonalWiki 서버의 img 폴더에 복사해 주세요.\n\n",
            );
            notice.push_str(&self.attachment_root.display().to_string());
            notice.push_str("\n\n");
            notice.push_str(&referenced.join("\n"));
        }
        self.open(doc.slug, preserve_scroll, true);
        if !notice.is_empty() {
            self.message("문서 저장 완료", notice);
        }
    }

    fn download(&mut self, url: String) {
        if self.busy() {
            return;
        }
        let path = url.split(['?', '#']).next().unwrap_or_default();
        let name = path.rsplit('/').next().unwrap_or("attachment");
        let name = percent_decode_str(name).decode_utf8_lossy();
        if let Some(target) = rfd::FileDialog::new()
            .set_title("첨부 파일 저장")
            .set_file_name(name.as_ref())
            .save_file()
        {
            let cancel = Arc::new(AtomicBool::new(false));
            self.submit(
                Job::Download {
                    url,
                    target,
                    cancel: cancel.clone(),
                },
                Pending::Download(cancel),
                "첨부 파일을 받는 중…",
            );
        }
    }

    fn close(&mut self, ctx: &egui::Context) {
        if let Some(Pending::Download(cancel)) = &self.pending {
            cancel.store(true, Ordering::Relaxed);
            self.close_after_download = true;
            self.status = "다운로드를 취소하는 중…".into();
        } else {
            self.allow_close = true;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
    }

    fn handle_render_actions(&mut self, context: &egui::Context, actions: Vec<RenderAction>) {
        for action in actions {
            match action {
                RenderAction::OpenDocument(slug) => self.navigate(context, Navigation::Open(slug)),
                RenderAction::NewDocument(title) => self.navigate(context, Navigation::New(title)),
                RenderAction::OpenExternal(url) => {
                    if let Some(url) = api::external_url(&url) {
                        context.open_url(egui::OpenUrl::new_tab(url));
                    }
                }
                RenderAction::DownloadFile(url) => self.download(url),
                RenderAction::OpenTag(tag) => {
                    self.search.clear();
                    self.search_at = None;
                    self.list(Listing::Tag(tag));
                }
            }
        }
    }

    fn navigation(&mut self, ui: &mut Ui) {
        ui.heading("PersonalWikiClient");
        ui.add_space(3.0);
        ui.horizontal_wrapped(|ui| {
            let enabled = !self.busy();
            if ui
                .add_enabled(enabled && self.connected, Button::new("새 문서"))
                .clicked()
            {
                self.navigate(ui.ctx(), Navigation::New(String::new()));
            }
            if ui.add_enabled(enabled, Button::new("새로 고침")).clicked() {
                self.search.clear();
                self.search_at = None;
                self.images.change_port(self.port);
                if self.connected {
                    self.list(Listing::All);
                } else {
                    self.submit(
                        Job::Connect,
                        Pending::Connect,
                        "PersonalWiki에 연결하는 중…",
                    );
                }
            }
            if ui.add_enabled(enabled, Button::new("연결·글꼴")).clicked() {
                self.setup();
            }
        });
        let search = ui.add_enabled(
            self.connected,
            TextEdit::singleline(&mut self.search)
                .desired_width(f32::INFINITY)
                .hint_text("문서 검색"),
        );
        let enter = search.lost_focus() && ui.input(|input| input.key_pressed(Key::Enter));
        if search.changed() || enter {
            self.search_at = Some(Instant::now() + if enter { Duration::ZERO } else { DEBOUNCE });
            ui.ctx().request_repaint_after(DEBOUNCE);
        }
        if let Listing::Tag(tag) = &self.listing {
            ui.label(RichText::new(format!("#{tag}")).strong());
        }
        ui.separator();
        ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
            ui.label(
                RichText::new(format!("127.0.0.1:{}", self.port))
                    .monospace()
                    .weak(),
            );
            ui.label(RichText::new(&self.status).small().weak());
            if let Some(Pending::Download(cancel)) = &self.pending
                && ui
                    .add_enabled(
                        !cancel.load(Ordering::Relaxed),
                        Button::new("다운로드 취소"),
                    )
                    .clicked()
            {
                cancel.store(true, Ordering::Relaxed);
                self.status = "다운로드를 취소하는 중…".into();
            }
            ui.separator();
            ui.allocate_ui_with_layout(
                ui.available_size(),
                egui::Layout::top_down(egui::Align::Min),
                |ui| {
                    let docs = if matches!(self.listing, Listing::All) {
                        &self.all
                    } else {
                        &self.filtered
                    };
                    let active = self
                        .document
                        .as_ref()
                        .map(|payload| payload.document.slug.as_str());
                    let mut selected = None;
                    ScrollArea::vertical()
                        .id_salt("wiki-navigation-list")
                        .auto_shrink([false, false])
                        .show_rows(ui, 30.0, docs.len(), |ui, rows| {
                            for doc in &docs[rows] {
                                let selected_here = active == Some(doc.slug.as_str());
                                let item = Button::selectable(selected_here, &doc.title)
                                    .truncate()
                                    .min_size(egui::vec2(ui.available_width(), 30.0));
                                if ui
                                    .add_enabled(!self.busy(), item)
                                    .on_hover_text(&doc.title)
                                    .clicked()
                                {
                                    selected = Some(doc.slug.clone());
                                }
                            }
                        });
                    if let Some(slug) = selected {
                        self.navigate(ui.ctx(), Navigation::Open(slug));
                    }
                },
            );
        });
    }

    fn reader(&mut self, ui: &mut Ui) {
        let Some(payload) = self.document.as_ref() else {
            ui.add_space(22.0);
            ui.heading(if self.connected {
                "PersonalWiki"
            } else {
                "PersonalWiki 연결"
            });
            if self.connected {
                ui.label("왼쪽 목록에서 문서를 선택하거나 새 문서를 만드세요.");
            } else if self.busy() {
                ui.spinner();
            } else {
                ui.label("PersonalWiki 서버가 실행 중인지 확인해 주세요.");
                ui.horizontal(|ui| {
                    if ui.button("다시 시도").clicked() {
                        self.submit(
                            Job::Connect,
                            Pending::Connect,
                            "PersonalWiki에 연결하는 중…",
                        );
                    }
                    if ui.button("연결·글꼴").clicked() {
                        self.setup();
                    }
                });
            }
            return;
        };
        let mut edit = false;
        let mut delete = false;
        ui.horizontal(|ui| {
            edit = ui.add_enabled(!self.busy(), Button::new("편집")).clicked();
            delete = ui.add_enabled(!self.busy(), Button::new("삭제")).clicked();
        });
        if edit {
            let editor = Editor::from_doc(Some(&payload.document), "");
            self.begin_editor(editor);
            return;
        }
        if delete {
            self.dialog = Some(Dialog::Delete);
        }
        ui.heading(RichText::new(&payload.document.title).size(26.0));
        if let Some(updated) = &payload.document.updated_at {
            ui.label(RichText::new(format!("수정 {updated}")).small().weak());
        }
        let mut actions = Vec::new();
        ui.horizontal_wrapped(|ui| {
            for tag in &payload.document.tags {
                if ui.link(format!("#{tag}")).clicked() {
                    actions.push(RenderAction::OpenTag(tag.clone()));
                }
            }
        });
        ui.separator();
        ScrollArea::vertical()
            .id_salt(("wiki-document", self.document_scroll_id))
            .auto_shrink([false, false])
            .show(ui, |ui| {
                actions.extend(
                    self.renderer
                        .show(ui, &payload.ast, |source| self.images.lookup(source)),
                );
                if !payload.backlinks.is_empty() {
                    ui.add_space(12.0);
                    ui.separator();
                    ui.label(RichText::new("이 문서를 참조한 문서").strong());
                    for link in &payload.backlinks {
                        if ui.link(&link.title).clicked() {
                            actions.push(RenderAction::OpenDocument(link.slug.clone()));
                        }
                    }
                }
            });
        self.handle_render_actions(ui.ctx(), actions);
    }

    fn editor(&mut self, ui: &mut Ui) {
        let enabled = !self.busy();
        let editor_serial = self.editor_serial;
        let id = editor_id(editor_serial);
        let mut action = None;
        let mut attachment = None;
        let mut clipboard_error = None;
        let (text_paste, paste_release, command_down) = ui.input(|input| {
            let text = input
                .events
                .iter()
                .any(|event| matches!(event, egui::Event::Paste(_)));
            let release = input.events.iter().any(|event| {
                matches!(event,
                egui::Event::Key { key, physical_key, pressed: false, modifiers, .. }
                if modifiers.command && (*key == Key::V || *physical_key == Some(Key::V)))
            });
            (text, release, input.modifiers.command)
        });
        let focused = ui.ctx().memory(|memory| memory.has_focus(id));
        if enabled && focused && (text_paste || (paste_release && !self.paste_claimed)) {
            match assets::clipboard_attachment() {
                Ok(Some(input)) => {
                    ui.input_mut(|input| {
                        input
                            .events
                            .retain(|event| !matches!(event, egui::Event::Paste(_)))
                    });
                    attachment = Some(input);
                    self.paste_claimed = text_paste && !paste_release;
                }
                Ok(None) => {}
                Err(error) => clipboard_error = Some(error.to_string()),
            }
        }
        if paste_release || !command_down || !focused {
            self.paste_claimed = false;
        }
        if enabled {
            let paths = ui.input(|input| {
                input
                    .raw
                    .dropped_files
                    .iter()
                    .filter_map(|file| file.path.clone())
                    .collect::<Vec<_>>()
            });
            if !paths.is_empty() {
                attachment = assets::dropped_files(paths);
                if attachment.is_none() {
                    clipboard_error = Some(
                        "PNG, JPEG, GIF, BMP 또는 WebP 이미지 파일만 첨부할 수 있습니다.".into(),
                    );
                }
            }
        }
        let Some(editor) = &mut self.editor else {
            return;
        };
        ui.heading(if editor.slug.is_some() {
            "문서 편집"
        } else {
            "새 문서"
        });
        ui.add_enabled_ui(enabled, |ui| {
            ui.label("제목");
            let title = ui.add(
                TextEdit::singleline(&mut editor.title)
                    .id(Id::new(("wiki-title", editor_serial)))
                    .desired_width(f32::INFINITY),
            );
            if std::mem::take(&mut editor.focus_title) {
                title.request_focus();
            }
            ui.label("태그 (쉼표 구분)");
            ui.add(
                TextEdit::singleline(&mut editor.tags)
                    .id(Id::new(("wiki-tags", editor_serial)))
                    .desired_width(f32::INFINITY),
            );
            ui.label("본문");
            let height = (ui.available_height() - 52.0).max(200.0);
            ScrollArea::both()
                .id_salt(("wiki-source-scroll", editor_serial))
                .max_height(height)
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    let mut edit = TextEdit::multiline(&mut editor.source)
                        .id(id)
                        .desired_width(f32::INFINITY)
                        .min_size(egui::vec2(0.0, height - 10.0))
                        .code_editor()
                        .show(ui);
                    if let Some(range) = edit.cursor_range {
                        let ordered = range.as_sorted_char_range();
                        editor.position = Some((ordered.start, ordered.end));
                    }
                    if let Some(caret) = editor.pending_caret.take() {
                        edit.state
                            .cursor
                            .set_char_range(Some(egui::text::CCursorRange::one(
                                egui::text::CCursor::new(caret),
                            )));
                        edit.state.store(ui.ctx(), id);
                        edit.response.request_focus();
                    }
                });
            ui.horizontal_wrapped(|ui| {
                if ui.button("저장").clicked()
                    || ui.input_mut(|input| input.consume_key(egui::Modifiers::COMMAND, Key::S))
                {
                    action = Some(0);
                }
                if ui.button("네이티브 미리보기").clicked() {
                    action = Some(1);
                }
                if ui.button("태그 추천").clicked() {
                    action = Some(2);
                }
                if ui.button("취소").clicked() {
                    action = Some(3);
                }
                if ui.button("이미지 붙여넣기").clicked() {
                    action = Some(4);
                }
            });
        });
        if action == Some(4) && attachment.is_none() {
            match assets::clipboard_attachment() {
                Ok(Some(input)) => attachment = Some(input),
                Ok(None) => clipboard_error = Some("클립보드에 이미지가 없습니다.".into()),
                Err(error) => clipboard_error = Some(error.to_string()),
            }
        }
        if let Some(message) = clipboard_error {
            self.message("이미지 첨부", message);
        }
        if let Some(input) = attachment {
            self.submit(
                Job::Attach {
                    input,
                    root: self.attachment_root.clone(),
                },
                Pending::Other,
                "이미지를 저장하는 중…",
            );
        }
        match action {
            Some(0) => self.save(SaveOptions::default()),
            Some(1) => {
                let source = self
                    .editor
                    .as_ref()
                    .map(|editor| editor.source.clone())
                    .unwrap_or_default();
                self.submit(
                    Job::Preview(source),
                    Pending::Other,
                    "미리보기를 만드는 중…",
                );
            }
            Some(2) => {
                if let Some(editor) = &self.editor {
                    self.submit(
                        Job::Suggest {
                            slug: editor.slug.clone(),
                            title: editor.title.clone(),
                            content: editor.source.clone(),
                            tags: parse_tags(&editor.tags),
                        },
                        Pending::Other,
                        "태그를 추천하는 중…",
                    );
                }
            }
            Some(3) => self.navigate(ui.ctx(), Navigation::Restore),
            _ => {}
        }
    }

    fn show_preview(&mut self, ctx: &egui::Context) {
        let Some(ast) = &self.preview else { return };
        let mut open = true;
        let mut actions = Vec::new();
        egui::Window::new("네이티브 미리보기")
            .open(&mut open)
            .default_size([740.0, 570.0])
            .show(ctx, |ui| {
                ScrollArea::vertical()
                    .id_salt("wiki-preview-scroll")
                    .show(ui, |ui| {
                        actions = self
                            .preview_renderer
                            .show(ui, ast, |source| self.images.lookup(source));
                    });
            });
        if !open
            || actions.iter().any(|action| {
                matches!(
                    action,
                    RenderAction::OpenDocument(_) | RenderAction::NewDocument(_)
                )
            })
        {
            self.preview = None;
        }
        self.handle_render_actions(ctx, actions);
    }

    fn show_dialog(&mut self, ctx: &egui::Context) {
        let Some(mut dialog) = self.dialog.take() else {
            return;
        };
        let caption = match &dialog {
            Dialog::Settings { .. } => "연결·글꼴",
            Dialog::Discard(_) => "편집 내용 확인",
            Dialog::Delete => "문서 삭제",
            Dialog::Tags { .. } => "태그 확인",
            Dialog::Spelling { .. } => "맞춤법 확인",
            Dialog::Suggestions(_) => "태그 추천",
            Dialog::Message { title, .. } => title,
        };
        let mut choice = None;
        egui::Modal::new(Id::new("wiki-dialog")).show(ctx, |ui| {
            ui.set_width(430.0);
            ui.heading(caption);
            match &mut dialog {
                Dialog::Settings { port, font, error } => {
                    ui.label("PersonalWiki localhost 포트");
                    ui.text_edit_singleline(port);
                    ui.label("클라이언트 표시 글꼴");
                    ui.text_edit_singleline(font);
                    egui::ComboBox::from_id_salt("wiki-font-family")
                        .selected_text("설치된 글꼴")
                        .height(220.0)
                        .show_ui(ui, |ui| {
                            for family in &self.fonts.names {
                                ui.selectable_value(font, family.clone(), family);
                            }
                        });
                    if let Some(error) = error {
                        ui.colored_label(Color32::DARK_RED, error.as_str());
                    }
                    choices(ui, &mut choice, &["저장", "취소"]);
                }
                Dialog::Discard(_) => {
                    ui.label("저장하지 않은 편집 내용을 버릴까요?");
                    choices(ui, &mut choice, &["버리기", "계속 편집"]);
                }
                Dialog::Delete => {
                    if let Some(doc) = &self.document {
                        ui.label(format!("‘{}’ 문서를 삭제할까요?", doc.document.title));
                    }
                    choices(ui, &mut choice, &["삭제", "취소"]);
                }
                Dialog::Tags {
                    message,
                    suggestions,
                    ..
                } => {
                    ui.label(message.as_str());
                    if !suggestions.is_empty() {
                        ui.label(format!("추천 태그 · {}", suggestions.join(", ")));
                    }
                    choices(ui, &mut choice, &["계속 저장", "취소"]);
                }
                Dialog::Spelling {
                    message, samples, ..
                } => {
                    ui.label(message.as_str());
                    for sample in samples {
                        ui.label(sample.as_str());
                    }
                    choices(ui, &mut choice, &["그대로 저장", "취소", "자동 수정"]);
                }
                Dialog::Suggestions(tags) => {
                    ui.label(tags.join(", "));
                    choices(ui, &mut choice, &["태그에 추가", "취소"]);
                }
                Dialog::Message { message, .. } => {
                    ui.label(message.as_str());
                    choices(ui, &mut choice, &["확인"]);
                }
            }
        });
        if ctx.input_mut(|input| input.consume_key(egui::Modifiers::NONE, Key::Escape)) {
            return;
        }
        match (dialog, choice) {
            (mut dialog @ Dialog::Settings { .. }, Some(0)) => {
                let Dialog::Settings { port, font, error } = &mut dialog else {
                    return;
                };
                if let Some(port) = port.trim().parse::<u16>().ok().filter(|port| *port > 0) {
                    let settings = Settings {
                        server_port: port,
                        font_family: settings::normalized_font(font),
                    };
                    if self.port != port && self.dirty() {
                        self.dialog = Some(Dialog::Discard(Navigation::Settings(settings)));
                    } else {
                        self.save_settings(ctx, settings);
                    }
                } else {
                    *error = Some("포트는 1부터 65535까지 입력해 주세요.".into());
                    self.dialog = Some(dialog);
                }
            }
            (Dialog::Discard(target), Some(0)) => self.apply_navigation(ctx, target),
            (Dialog::Delete, Some(0)) => {
                if let Some(payload) = &self.document {
                    self.submit(
                        Job::Delete(payload.document.slug.clone()),
                        Pending::Deleting,
                        "삭제 중…",
                    );
                }
            }
            (Dialog::Tags { mut options, .. }, Some(0)) => {
                options.ignore_tag_warning = true;
                self.save(options);
            }
            (Dialog::Spelling { mut options, .. }, Some(choice @ (0 | 2))) => {
                options.spelling_action = Some(
                    if choice == 0 {
                        "save_as_is"
                    } else {
                        "auto_fix"
                    }
                    .into(),
                );
                self.save(options);
            }
            (Dialog::Suggestions(tags), Some(0)) => {
                if let Some(editor) = &mut self.editor {
                    editor.tags =
                        parse_tags(&format!("{},{}", editor.tags, tags.join(","))).join(", ");
                }
            }
            (dialog, None) => self.dialog = Some(dialog),
            _ => {}
        }
    }
}

impl eframe::App for ClientApp {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if let Ok(output) = self.worker.results.try_recv() {
            self.response(ctx, output);
            if self.close_after_download {
                self.close_after_download = false;
                self.close(ctx);
            }
        }
        self.images.update(ctx);
        if let Some(at) = self.search_at {
            let remaining = at.saturating_duration_since(Instant::now());
            if remaining.is_zero()
                && !self.busy()
                && self.connected
                && self.dialog.is_none()
                && self.preview.is_none()
            {
                self.search_at = None;
                let query = self.search.trim();
                if query.is_empty() {
                    self.listing = Listing::All;
                    self.status = format!("문서 {}개", self.all.len());
                } else {
                    self.list(Listing::Search(query.to_owned()));
                }
            } else if !remaining.is_zero() {
                ctx.request_repaint_after(remaining);
            }
        }
        if ctx.input(|input| input.viewport().close_requested()) && !self.allow_close {
            let writing = matches!(self.pending, Some(Pending::Saving(_) | Pending::Deleting));
            if self.dirty() || writing || matches!(self.pending, Some(Pending::Download(_))) {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                if !writing && self.dirty() {
                    self.dialog = Some(Dialog::Discard(Navigation::Close));
                } else if !writing {
                    self.close(ctx);
                }
            } else {
                self.allow_close = true;
            }
        }
    }

    fn ui(&mut self, ui: &mut Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        if self.preview.is_some() {
            ui.disable();
        }
        egui::Panel::left("wiki-navigation")
            .default_size(325.0)
            .min_size(248.0)
            .frame(Frame::new().fill(NAVIGATION).inner_margin(Margin::same(14)))
            .show_inside(ui, |ui| self.navigation(ui));
        egui::CentralPanel::default()
            .frame(Frame::new().fill(PAPER).inner_margin(Margin::same(20)))
            .show_inside(ui, |ui| {
                if self.editor.is_some() {
                    self.editor(ui);
                } else {
                    self.reader(ui);
                }
            });
        self.show_preview(&ctx);
        self.show_dialog(&ctx);
    }
}

fn choices(ui: &mut Ui, picked: &mut Option<usize>, labels: &[&str]) {
    ui.add_space(10.0);
    ui.horizontal_wrapped(|ui| {
        for (index, label) in labels.iter().enumerate() {
            if ui.button(*label).clicked() {
                *picked = Some(index);
            }
        }
    });
}

fn editor_id(serial: u64) -> Id {
    Id::new((EDITOR_ID, serial))
}

fn set_style(context: &egui::Context) {
    let mut style = (*context.global_style()).clone();
    style.visuals = egui::Visuals::light();
    style.visuals.panel_fill = PAPER;
    style.visuals.window_fill = PAPER;
    style.visuals.override_text_color = Some(Color32::from_gray(30));
    style.visuals.selection.bg_fill = Color32::from_rgb(221, 231, 207);
    style.visuals.hyperlink_color = Color32::from_rgb(39, 88, 117);
    style.spacing.item_spacing = egui::vec2(7.0, 8.0);
    style
        .text_styles
        .insert(egui::TextStyle::Body, FontId::proportional(15.0));
    style
        .text_styles
        .insert(egui::TextStyle::Monospace, FontId::monospace(14.0));
    context.set_global_style(style);
}

fn parse_tags(value: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    value
        .split(',')
        .map(str::trim)
        .filter(|tag| !tag.is_empty() && seen.insert(caseless::default_case_fold_str(tag)))
        .map(str::to_owned)
        .collect()
}

pub fn startup_error(message: &str) {
    rfd::MessageDialog::new()
        .set_title("PersonalWikiClient")
        .set_description(message)
        .set_level(rfd::MessageLevel::Error)
        .show();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_markup_replaces_character_selection() {
        let mut editor = Editor::from_doc(None, "");
        editor.source = "안녕하세요 世界".into();
        editor.position = Some((6, 8));
        editor.insert(vec![Attachment {
            relative: "20261202/예시.webp".to_owned(),
        }]);
        assert_eq!(editor.source, "안녕하세요 ![[20261202/예시.webp]]");
    }

    #[test]
    fn adding_tags_keeps_first_spelling() {
        assert_eq!(
            parse_tags(" SQLite,sqlite,한글, , 日本語"),
            ["SQLite", "한글", "日本語"]
        );
    }

    #[test]
    fn editor_cursor_and_undo_state_are_scoped_to_each_session() {
        let context = egui::Context::default();
        let mut first = egui::text_edit::TextEditState::default();
        first
            .cursor
            .set_char_range(Some(egui::text::CCursorRange::one(
                egui::text::CCursor::new(8),
            )));
        first.store(&context, editor_id(41));
        assert!(egui::text_edit::TextEditState::load(&context, editor_id(41)).is_some());
        assert!(egui::text_edit::TextEditState::load(&context, editor_id(42)).is_none());
    }
}
