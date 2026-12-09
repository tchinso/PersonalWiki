use std::{borrow::Cow, collections::HashMap};

use eframe::egui::{
    self, Align, Color32, FontFamily, FontId, Frame, Layout, Rect, RichText, Sense, Stroke,
    StrokeKind, TextureId, Ui, UiBuilder, Vec2, pos2,
    text::{LayoutJob, TextFormat},
    vec2,
};
use percent_encoding::percent_decode_str;
use serde_json::{Map, Value};

use crate::api::{AstNode, external_url};

const MAX_DEPTH: usize = 64;
const MAX_COLUMNS: usize = 256;
const BOLD_FAMILY: &str = "wiki-bold";
const TABLE_PADDING: f32 = 7.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenderAction {
    OpenDocument(String),
    NewDocument(String),
    OpenExternal(String),
    DownloadFile(String),
    OpenTag(String),
}

pub enum ImageState {
    Loading,
    Ready(TextureId, Vec2),
    Failed,
}

/// Each document viewport owns its renderer. Replacing a document resets egui
/// IDs for disclosure widgets and invalidates measured block geometry.
#[derive(Default)]
pub struct NativeRenderer {
    generation: u64,
    heights: Vec<f32>,
    image_sizes: HashMap<String, Vec2>,
    width: f32,
    text_size: f32,
    pending_anchor: Option<String>,
}

impl NativeRenderer {
    pub fn clear(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.invalidate_layout();
        self.image_sizes.clear();
        self.pending_anchor = None;
    }

    pub fn invalidate_layout(&mut self) {
        self.heights.clear();
    }

    pub fn show(
        &mut self,
        ui: &mut Ui,
        nodes: &[AstNode],
        image: impl FnMut(&str) -> ImageState,
    ) -> Vec<RenderAction> {
        let width = ui.available_width();
        let text_size = egui::TextStyle::Body.resolve(ui.style()).size;
        if (self.width - width).abs() > 0.5
            || (self.text_size - text_size).abs() > 0.1
            || self.heights.len() != nodes.len()
        {
            self.width = width;
            self.text_size = text_size;
            self.heights.clear();
            self.heights.resize(nodes.len(), 0.0);
        }

        let bold = FontFamily::Name(BOLD_FAMILY.into());
        let has_bold = ui.fonts(|fonts| fonts.families().contains(&bold));
        let retry_anchor = self.pending_anchor.is_none();
        let mut frame = RenderFrame {
            actions: Vec::new(),
            anchors: HashMap::new(),
            pending_anchor: self.pending_anchor.take(),
            nodes,
            image,
            image_sizes: &mut self.image_sizes,
            plain: egui::TextStyle::Body.resolve(ui.style()),
            bold: if has_bold {
                bold
            } else {
                FontFamily::Proportional
            },
        };
        ui.push_id(self.generation, |ui| {
            for (index, (node, height)) in nodes.iter().zip(&mut self.heights).enumerate() {
                // Reuse the measured height of blocks outside the viewport.
                // An anchor jump lays out every block so a deep target is found.
                let origin = ui.next_widget_position();
                let rect = Rect::from_min_size(origin, vec2(width, *height));
                if *height > 0.0 && frame.pending_anchor.is_none() && !ui.is_rect_visible(rect) {
                    ui.add_space(*height);
                    continue;
                }
                ui.push_id(index, |ui| frame.block(ui, node, 0));
                *height = ui.next_widget_position().y - origin.y;
            }
        });
        if let Some(anchor) = frame.pending_anchor.take() {
            if let Some(target) = frame.anchors.get(&anchor) {
                ui.scroll_to_rect(*target, Some(Align::TOP));
            } else if retry_anchor {
                self.pending_anchor = Some(anchor);
            }
        }
        frame.actions
    }
}

struct RenderFrame<'a, F> {
    actions: Vec<RenderAction>,
    anchors: HashMap<String, Rect>,
    pending_anchor: Option<String>,
    nodes: &'a [AstNode],
    image: F,
    image_sizes: &'a mut HashMap<String, Vec2>,
    plain: FontId,
    bold: FontFamily,
}

#[derive(Clone, Copy)]
struct ImageBox {
    width: Option<f32>,
    height: Option<f32>,
}

impl ImageBox {
    fn is_fixed(self) -> bool {
        self.width.is_some() && self.height.is_some()
    }

    fn size(self, natural: Option<Vec2>, available_width: f32) -> Vec2 {
        // Keep a useful placeholder before the decoder reports an aspect.
        let natural = natural.unwrap_or(vec2(560.0, 315.0));
        let size = match (self.width, self.height) {
            (Some(width), Some(height)) => vec2(width, height),
            (Some(width), None) => vec2(width, width * natural.y / natural.x),
            (None, Some(height)) => vec2(height * natural.x / natural.y, height),
            (None, None) => natural * (560.0 / natural.x).min(315.0 / natural.y).min(1.0),
        };
        let scale = (available_width / size.x)
            .min(960.0 / size.x)
            .min(640.0 / size.y)
            .clamp(0.0, 1.0);
        (size * scale).max(Vec2::splat(1.0))
    }
}

#[derive(Clone, Copy)]
struct InlineStyle {
    italic: bool,
    strong: bool,
    strike: bool,
    monospace: bool,
    background: Color32,
    color: Color32,
}

impl InlineStyle {
    fn normal(ui: &Ui) -> Self {
        Self {
            italic: false,
            strong: false,
            strike: false,
            monospace: false,
            background: Color32::TRANSPARENT,
            color: ui.visuals().text_color(),
        }
    }
}

impl<F: FnMut(&str) -> ImageState> RenderFrame<'_, F> {
    fn blocks(&mut self, ui: &mut Ui, nodes: &[AstNode], depth: usize) {
        for (index, node) in nodes.iter().enumerate() {
            ui.push_id(index, |ui| self.block(ui, node, depth));
        }
    }

    fn block(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        if depth >= MAX_DEPTH {
            ui.label(&node.text);
            return;
        }
        match normalize_kind(&node.kind).as_ref() {
            "blank_line" => {}
            "paragraph" | "block_text" => self.paragraph(ui, node, depth),
            "heading" => self.heading(ui, node),
            "block_code" | "fenced_code" | "code_block" => self.code(ui, node),
            "block_quote" | "blockquote" => {
                let stroke = Stroke::new(1.0_f32, Color32::from_rgb(172, 148, 211));
                Frame::new()
                    .fill(ui.visuals().faint_bg_color)
                    .stroke(stroke)
                    .inner_margin(12)
                    .show(ui, |ui| self.nested(ui, node, depth + 1));
            }
            "list" | "task_list" => self.list(ui, node, depth),
            "table" => self.table(ui, node, depth),
            "thematic_break" | "hr" => {
                ui.separator();
            }
            "callout" => self.callout(ui, node, depth),
            "folded_template" | "folded_template_block" | "folded_template_inline" => {
                self.template(ui, node, depth);
            }
            "template" | "template_block" | "template_inline" => {
                if bool_attr(node, &["folded"]) {
                    self.template(ui, node, depth);
                } else {
                    self.nested(ui, node, depth + 1);
                }
            }
            "toc" => self.toc(ui, node),
            "image" | "image_embed" => self.image_block(ui, node),
            "youtube" | "youtube_embed" => self.youtube(ui, node),
            "tag_embed" | "tag_document_list" => self.tag_embed(ui, node),
            "raw_embed" => self.raw_embed(ui, node, depth),
            "html_block" | "block_html" | "html" | "inline_html" => {
                ui.label(RichText::new(literal_html(&plain_text(node))).weak());
            }
            "footnotes" => {
                ui.separator();
                ui.label(self.strong_text("각주"));
                self.blocks(ui, &node.children, depth + 1);
            }
            "footnote_item" | "footnote" => self.footnote(ui, node, depth),
            "link" | "wiki_link" | "footnote_ref" | "spoiler" | "kbd" | "codespan"
            | "inline_code" | "emphasis" | "strong" | "bold" | "italic" | "highlight"
            | "strikethrough" | "linebreak" | "softbreak" => {
                self.inline_flow(ui, std::slice::from_ref(node), "", Align::LEFT, depth + 1);
            }
            _ => self.nested(ui, node, depth + 1),
        }
    }

    fn nested(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        if node.children.is_empty() {
            if !node.text.is_empty() {
                ui.add(egui::Label::new(&node.text).wrap());
            }
        } else {
            self.blocks(ui, &node.children, depth);
        }
    }

    fn paragraph(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        self.inline_flow(ui, &node.children, &node.text, Align::LEFT, depth + 1)
    }

    fn strong_text(&self, text: impl Into<String>) -> RichText {
        RichText::new(text).family(self.bold.clone()).strong()
    }

    fn heading(&mut self, ui: &mut Ui, node: &AstNode) {
        let level = heading_level(node);
        let extra_size = [16.0, 10.0, 6.0, 3.0, 1.0, 1.0][level as usize - 1];
        if level != 1 {
            ui.add_space(5.0);
        }
        let text = self
            .strong_text(plain_text(node).into_owned())
            .size(self.plain.size + extra_size);
        let response = ui.add(egui::Label::new(text).wrap());
        if let Some(anchor) = str_attr(node, &["anchor", "id"]) {
            self.anchors.insert(anchor.to_lowercase(), response.rect);
        }
    }

    fn code(&mut self, ui: &mut Ui, node: &AstNode) {
        let text = plain_text(node);
        let dark = Color32::from_rgb(34, 39, 43);
        let code = RichText::new(text.into_owned())
            .monospace()
            .color(Color32::from_gray(245));
        Frame::new()
            .fill(dark)
            .corner_radius(5)
            .inner_margin(10)
            .show(ui, |ui| {
                ui.set_min_width(ui.available_width());
                egui::ScrollArea::both().max_height(330.0).show(ui, |ui| {
                    ui.add(egui::Label::new(code).extend().selectable(true));
                });
            });
    }

    fn list(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        let ordered = bool_attr(node, &["ordered"]);
        let mut number = int_attr(node, &["start"]).unwrap_or(1);
        for (index, item) in node.children.iter().enumerate() {
            let kind = normalize_kind(&item.kind);
            if !matches!(kind.as_ref(), "list_item" | "task_list_item" | "item") {
                continue;
            }
            let check = attr(item, &["checked"]).and_then(Value::as_bool);
            let marker = if kind == "task_list_item" || check.is_some() {
                if check == Some(true) {
                    "☑".into()
                } else {
                    "☐".into()
                }
            } else if ordered {
                format!("{number}.")
            } else {
                "•".into()
            };
            number = number.saturating_add(1);
            ui.push_id(index, |ui| {
                ui.horizontal_top(|ui| {
                    ui.label(self.strong_text(marker));
                    ui.vertical(|ui| self.nested(ui, item, depth + 1));
                })
            });
        }
    }

    fn callout(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        let (caption, color) = match str_attr(node, &["level", "kind"]).unwrap_or("note") {
            "info" => ("ⓘ", Color32::from_rgb(79, 128, 50)),
            "warn" | "warning" => ("⚠", Color32::from_rgb(182, 110, 20)),
            "danger" => ("!", Color32::from_rgb(207, 53, 65)),
            _ => ("◆", Color32::from_rgb(133, 94, 189)),
        };
        Frame::new()
            .stroke(Stroke::new(1.5_f32, color))
            .fill(ui.visuals().faint_bg_color)
            .inner_margin(10)
            .corner_radius(5)
            .show(ui, |ui| {
                ui.set_min_width(ui.available_width());
                ui.horizontal_top(|ui| {
                    ui.label(self.strong_text(caption).color(color));
                    ui.vertical(|ui| self.paragraph(ui, node, depth + 1));
                });
            });
    }

    fn template(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        let reference = str_attr(node, &["ref", "title"]).unwrap_or("템플릿");
        egui::CollapsingHeader::new(self.strong_text(format!("템플릿 · {reference}")))
            .default_open(false)
            .show(ui, |ui| self.nested(ui, node, depth + 1));
    }

    fn table(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        let rows = table_rows(node);
        let columns = rows
            .iter()
            .map(|row| {
                row.children
                    .iter()
                    .map(cell_span)
                    .fold(0usize, usize::saturating_add)
            })
            .max()
            .unwrap_or(0)
            .min(MAX_COLUMNS);
        if columns == 0 {
            ui.label("[빈 표]");
            return;
        }
        let fractions = column_fractions(node, columns);
        let width = ui.available_width().max(columns as f32 * 34.0);
        let mut lefts = Vec::with_capacity(columns + 1);
        lefts.push(0.0);
        for fraction in fractions {
            lefts.push(lefts.last().copied().unwrap_or_default() + width * fraction);
        }
        egui::ScrollArea::horizontal()
            .auto_shrink([false, true])
            .show(ui, |ui| {
                ui.spacing_mut().item_spacing.y = 0.0;
                let border =
                    Stroke::new(1.0_f32, ui.visuals().widgets.noninteractive.bg_stroke.color);
                let row_count = rows.len();
                let mut column_available_at = vec![0; columns];
                let mut pending_cells = Vec::<(usize, _, Rect, Color32)>::new();
                for (row_index, row) in rows.into_iter().enumerate() {
                    ui.push_id(row_index, |ui| {
                        let origin = ui.next_widget_position();
                        let is_head =
                            matches!(
                                normalize_kind(&row.kind).as_ref(),
                                "table_head" | "table_header"
                            ) || row.children.iter().any(|cell| bool_attr(cell, &["head"]));
                        let fill = if is_head {
                            ui.visuals().faint_bg_color
                        } else {
                            ui.visuals().extreme_bg_color
                        };
                        let mut column = 0;
                        for (index, cell) in row.children.iter().take(columns).enumerate() {
                            while column < columns && row_index < column_available_at[column] {
                                column += 1;
                            }
                            if column == columns {
                                break;
                            }
                            let next = (column + cell_span(cell)).min(columns);
                            let rowspan = int_attr(cell, &["rowspan", "row_span"])
                                .unwrap_or(1)
                                .clamp(1, (row_count - row_index) as i64)
                                as usize;
                            let last_row = row_index + rowspan - 1;
                            column_available_at[column..next].fill(last_row + 1);
                            let mut rect = Rect::from_min_max(
                                pos2(origin.x + lefts[column], origin.y),
                                pos2(origin.x + lefts[next], f32::INFINITY),
                            );
                            let background = ui.painter().add(egui::Shape::Noop);
                            rect.max.y =
                                self.table_cell(ui, cell, index, rect, depth + 1) + TABLE_PADDING;
                            pending_cells.push((last_row, background, rect, fill));
                            column = next;
                        }
                        // A spanning cell can use the height of every row it covers.
                        let min_bottom = origin.y + self.plain.size + TABLE_PADDING * 2.0;
                        let bottom = pending_cells
                            .iter()
                            .filter(|(last_row, ..)| *last_row == row_index)
                            .map(|(_, _, rect, _)| rect.bottom())
                            .fold(min_bottom, f32::max);
                        pending_cells.retain_mut(|(last_row, background, rect, fill)| {
                            if *last_row != row_index {
                                return true;
                            }
                            rect.max.y = bottom;
                            ui.painter()
                                .set(*background, egui::Shape::rect_filled(*rect, 0, *fill));
                            ui.painter()
                                .rect_stroke(*rect, 0, border, StrokeKind::Inside);
                            false
                        });
                        ui.advance_cursor_after_rect(Rect::from_min_max(
                            origin,
                            pos2(origin.x + lefts[columns], bottom),
                        ));
                    });
                }
            });
    }

    fn table_cell(
        &mut self,
        ui: &mut Ui,
        cell: &AstNode,
        index: usize,
        rect: Rect,
        depth: usize,
    ) -> f32 {
        let mut max_rect = rect.shrink(TABLE_PADDING);
        max_rect.max.x = max_rect.right().max(max_rect.left());
        let align = match str_attr(cell, &["align"]).unwrap_or_default() {
            "center" => Align::Center,
            "right" => Align::Max,
            _ => Align::Min,
        };
        let mut cell_ui = ui.new_child(
            UiBuilder::new()
                .id_salt(index)
                .max_rect(max_rect)
                .layout(Layout::top_down(align)),
        );
        cell_ui.set_clip_rect(ui.clip_rect().intersect(rect));
        self.inline_flow(&mut cell_ui, &cell.children, &cell.text, align, depth);
        cell_ui.min_rect().bottom()
    }

    fn toc(&mut self, ui: &mut Ui, node: &AstNode) {
        let limit = int_attr(node, &["max_level", "maxLevel", "level"])
            .unwrap_or(2)
            .clamp(1, 6);
        let headings = attr(node, &["headings"]).and_then(Value::as_array);
        Frame::new()
            .inner_margin(10)
            .corner_radius(5)
            .fill(ui.visuals().faint_bg_color)
            .show(ui, |ui| {
                ui.label(self.strong_text("목차"));
                if let Some(items) = headings.filter(|values| !values.is_empty()) {
                    for value in items {
                        let Some(item) = value.as_object() else {
                            continue;
                        };
                        let data = item.get("attrs").and_then(Value::as_object).unwrap_or(item);
                        let level = data
                            .get("level")
                            .and_then(Value::as_i64)
                            .unwrap_or(1)
                            .clamp(1, 6);
                        if level > limit {
                            continue;
                        }
                        let Some(anchor) = map_str(data, &["anchor", "id"]) else {
                            continue;
                        };
                        let title = map_str(item, &["title", "text"]).unwrap_or(anchor);
                        self.toc_link(ui, level, anchor, title);
                    }
                } else {
                    let mut fallback = Vec::new();
                    collect_headings(self.nodes, &mut fallback, 0);
                    for heading in fallback {
                        let level = heading_level(heading);
                        if level > limit {
                            continue;
                        }
                        if let Some(anchor) = str_attr(heading, &["anchor", "id"]) {
                            self.toc_link(ui, level, anchor, &plain_text(heading));
                        }
                    }
                }
            });
    }

    fn toc_link(&mut self, ui: &mut Ui, level: i64, anchor: &str, title: &str) {
        ui.horizontal(|ui| {
            ui.add_space((level - 1) as f32 * 12.0);
            if ui.link(title).clicked() {
                self.pending_anchor = Some(anchor.to_lowercase());
                ui.ctx().request_repaint();
            }
        });
    }

    fn image_block(&mut self, ui: &mut Ui, node: &AstNode) {
        let url = str_attr(node, &["url", "src"]).unwrap_or(&node.text).trim();
        let alt = str_attr(node, &["alt", "title"])
            .filter(|alt| !alt.is_empty())
            .unwrap_or("이미지");
        let bounds = ImageBox {
            width: int_attr(node, &["width"]).map(|width| width.clamp(96, 960) as f32),
            height: int_attr(node, &["height"]).map(|height| height.clamp(64, 640) as f32),
        };
        ui.vertical(|ui| {
            self.render_image(ui, url, alt, bounds);
            ui.label(RichText::new(alt).italics().weak().small());
        });
    }

    fn render_image(&mut self, ui: &mut Ui, source: &str, alt: &str, bounds: ImageBox) {
        let available_width = ui.available_width();
        let remembered = self.image_sizes.get(source).copied();
        let placeholder = bounds.size(remembered, available_width);
        let probe = Rect::from_min_size(ui.next_widget_position(), placeholder);
        if !ui.is_rect_visible(probe) {
            ui.allocate_exact_size(placeholder, Sense::hover());
            return;
        }
        let state = if local_image_source(source) {
            (self.image)(source)
        } else if let Some(canonical) = external_url(source) {
            (self.image)(&canonical)
        } else {
            ImageState::Failed
        };
        let decoded = match state {
            ImageState::Ready(texture, size)
                if size.x.is_finite() && size.y.is_finite() && size.x > 0.0 && size.y > 0.0 =>
            {
                if !bounds.is_fixed() && remembered != Some(size) {
                    self.image_sizes.insert(source.to_owned(), size);
                }
                Some((texture, size))
            }
            _ => None,
        };
        let natural = decoded.map(|(_, size)| size).or(remembered);
        let (rect, _) =
            ui.allocate_exact_size(bounds.size(natural, available_width), Sense::hover());
        if let Some((texture, source_size)) = decoded {
            let scale = (rect.width() / source_size.x).min(rect.height() / source_size.y);
            let target = Rect::from_center_size(rect.center(), source_size * scale);
            ui.painter().image(
                texture,
                target,
                Rect::from_min_max(pos2(0.0, 0.0), pos2(1.0, 1.0)),
                Color32::WHITE,
            );
            return;
        }
        ui.painter()
            .rect_filled(rect, 4, ui.visuals().faint_bg_color);
        let text = match state {
            ImageState::Loading => "이미지 불러오는 중…".to_owned(),
            _ => format!("이미지를 불러올 수 없습니다 · {alt}"),
        };
        ui.painter().with_clip_rect(rect).text(
            rect.center(),
            egui::Align2::CENTER_CENTER,
            text,
            FontId::new(12.0, self.plain.family.clone()),
            ui.visuals().weak_text_color(),
        );
    }

    fn youtube(&mut self, ui: &mut Ui, node: &AstNode) {
        let id = str_attr(node, &["video_id", "videoId", "id"]).unwrap_or(&node.text);
        if !valid_youtube_id(id) {
            ui.label(RichText::new("잘못된 YouTube 동영상 주소").weak());
            return;
        }
        let start = int_attr(node, &["start"]).unwrap_or_default();
        let mut url = format!("https://www.youtube.com/watch?v={id}");
        if start > 0 {
            url.push_str(&format!("&t={start}"));
        }
        Frame::new()
            .fill(ui.visuals().faint_bg_color)
            .inner_margin(9)
            .corner_radius(5)
            .show(ui, |ui| {
                ui.horizontal_top(|ui| {
                    self.render_image(
                        ui,
                        &format!("https://i.ytimg.com/vi/{id}/hqdefault.jpg"),
                        "YouTube 썸네일",
                        ImageBox {
                            width: Some(160.0),
                            height: Some(90.0),
                        },
                    );
                    ui.vertical(|ui| {
                        ui.label(self.strong_text("YouTube"));
                        if ui.link("기본 브라우저에서 열기").clicked() {
                            self.actions.push(RenderAction::OpenExternal(url));
                        }
                    });
                });
            });
    }

    fn raw_embed(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        match str_attr(node, &["kind", "embed_type", "type"]).unwrap_or_default() {
            "image" => self.image_block(ui, node),
            "youtube" => self.youtube(ui, node),
            "tag" | "tag_embed" => self.tag_embed(ui, node),
            _ => self.nested(ui, node, depth + 1),
        }
    }

    fn tag_embed(&mut self, ui: &mut Ui, node: &AstNode) {
        ui.horizontal_wrapped(|ui| {
            let mut shown = false;
            for item in &node.children {
                let slug = str_attr(item, &["url", "href"])
                    .and_then(|url| prefix(url, "/doc/"))
                    .and_then(document_slug)
                    .or_else(|| str_attr(item, &["slug"]).and_then(document_slug));
                let Some(slug) = slug else {
                    continue;
                };
                let title = str_attr(item, &["title", "label"])
                    .map(Cow::Borrowed)
                    .unwrap_or_else(|| plain_text(item));
                let title = if title.is_empty() {
                    &slug
                } else {
                    title.as_ref()
                };
                if ui.link(title).clicked() {
                    self.actions.push(RenderAction::OpenDocument(slug));
                }
                shown = true;
            }
            if !shown {
                let documents = attr(node, &["documents", "items"]).and_then(Value::as_array);
                for item in documents.into_iter().flatten().filter_map(Value::as_object) {
                    let Some(slug) = map_str(item, &["slug", "target"]).and_then(document_slug)
                    else {
                        continue;
                    };
                    let title = map_str(item, &["title", "label"]).unwrap_or(&slug);
                    if ui.link(title).clicked() {
                        self.actions.push(RenderAction::OpenDocument(slug));
                    }
                    shown = true;
                }
            }
            if !shown {
                ui.label(RichText::new("해당 태그 문서가 없습니다.").weak());
            }
        });
    }

    fn footnote(&mut self, ui: &mut Ui, node: &AstNode, depth: usize) {
        let index = footnote_index(node);
        ui.horizontal_top(|ui| {
            let response = ui.link(format!("[{index}]"));
            self.anchors
                .insert(format!("footnote-{index}"), response.rect);
            if response.clicked() {
                self.pending_anchor = Some(format!("footnote-ref-{index}"));
                ui.ctx().request_repaint();
            }
            ui.vertical(|ui| self.nested(ui, node, depth + 1));
        });
    }

    fn inline_flow(
        &mut self,
        ui: &mut Ui,
        nodes: &[AstNode],
        fallback: &str,
        align: Align,
        depth: usize,
    ) {
        let style = InlineStyle::normal(ui);
        if nodes.is_empty() {
            if !fallback.is_empty() {
                ui.add(egui::Label::new(fallback).wrap());
            }
            return;
        }
        let layout = Layout::left_to_right(Align::Min)
            .with_main_wrap(true)
            .with_main_align(align);
        // The text row may wrap, but its initial height must be a single
        // line. A full-height child would position short text in the middle
        // of the remaining reader viewport.
        let initial_size = vec2(
            ui.available_size_before_wrap().x,
            ui.spacing().interact_size.y,
        );
        ui.allocate_ui_with_layout(initial_size, layout, |ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            let mut job = LayoutJob::default();
            self.inline(ui, nodes, style, &mut job, depth);
            flush_text(ui, &mut job);
        });
    }

    fn inline(
        &mut self,
        ui: &mut Ui,
        nodes: &[AstNode],
        style: InlineStyle,
        job: &mut LayoutJob,
        depth: usize,
    ) {
        for node in nodes {
            if depth >= MAX_DEPTH {
                self.append_text(job, &node.text, style);
                continue;
            }
            match normalize_kind(&node.kind).as_ref() {
                "text" => self.append_text(job, &node.text, style),
                "blank_line" => {}
                "softbreak" | "linebreak" | "hardbreak" => {
                    flush_text(ui, job);
                    ui.end_row();
                }
                "emphasis" | "italic" => {
                    self.inline_children(
                        ui,
                        node,
                        InlineStyle {
                            italic: true,
                            ..style
                        },
                        job,
                        depth,
                    );
                }
                "strong" | "bold" => {
                    self.inline_children(
                        ui,
                        node,
                        InlineStyle {
                            strong: true,
                            ..style
                        },
                        job,
                        depth,
                    );
                }
                "strikethrough" | "strike" => {
                    self.inline_children(
                        ui,
                        node,
                        InlineStyle {
                            strike: true,
                            ..style
                        },
                        job,
                        depth,
                    );
                }
                "highlight" | "mark" => {
                    let highlight = Color32::from_rgb(255, 234, 102);
                    let style = InlineStyle {
                        background: highlight,
                        color: Color32::from_gray(30),
                        ..style
                    };
                    self.inline_children(ui, node, style, job, depth);
                }
                "inline_code" | "codespan" | "code" => {
                    let style = InlineStyle {
                        background: ui.visuals().code_bg_color,
                        monospace: true,
                        ..style
                    };
                    self.append_text(job, &plain_text(node), style);
                }
                "kbd" => {
                    let style = InlineStyle {
                        background: ui.visuals().code_bg_color,
                        strong: true,
                        ..style
                    };
                    self.append_text(job, &format!(" {} ", plain_text(node)), style);
                }
                "html" | "inline_html" | "html_block" | "block_html" => {
                    let style = InlineStyle {
                        color: ui.visuals().weak_text_color(),
                        ..style
                    };
                    self.append_text(job, &node.text, style);
                }
                "link" | "wiki_link" => {
                    flush_text(ui, job);
                    self.link(ui, node, style);
                }
                "footnote_ref" => {
                    flush_text(ui, job);
                    self.footnote_ref(ui, node);
                }
                "spoiler" => {
                    flush_text(ui, job);
                    self.spoiler(ui, node);
                }
                "folded_template_inline" | "folded_template_block" | "folded_template" => {
                    flush_text(ui, job);
                    self.template(ui, node, depth);
                }
                "template" | "template_inline" | "template_block" => {
                    if bool_attr(node, &["folded"]) {
                        flush_text(ui, job);
                        self.template(ui, node, depth);
                    } else {
                        self.inline_children(ui, node, style, job, depth);
                    }
                }
                "image" | "image_embed" => {
                    flush_text(ui, job);
                    self.image_block(ui, node);
                }
                "youtube" | "youtube_embed" => {
                    flush_text(ui, job);
                    self.youtube(ui, node);
                }
                "tag_embed" | "tag_document_list" => {
                    flush_text(ui, job);
                    self.tag_embed(ui, node);
                }
                "raw_embed" => {
                    flush_text(ui, job);
                    self.raw_embed(ui, node, depth);
                }
                _ => self.inline_children(ui, node, style, job, depth),
            }
        }
    }

    fn inline_children(
        &mut self,
        ui: &mut Ui,
        node: &AstNode,
        style: InlineStyle,
        job: &mut LayoutJob,
        depth: usize,
    ) {
        if node.children.is_empty() {
            self.append_text(job, &node.text, style);
        } else {
            self.inline(ui, &node.children, style, job, depth + 1);
        }
    }

    fn append_text(&self, job: &mut LayoutJob, value: &str, style: InlineStyle) {
        if value.is_empty() {
            return;
        }
        let font = if style.monospace {
            FontId::monospace(self.plain.size)
        } else if style.strong {
            FontId::new(self.plain.size, self.bold.clone())
        } else {
            self.plain.clone()
        };
        let strikethrough = if style.strike {
            Stroke::new(1.0_f32, style.color)
        } else {
            Stroke::NONE
        };
        let format = TextFormat {
            font_id: font,
            color: style.color,
            background: style.background,
            italics: style.italic,
            strikethrough,
            ..Default::default()
        };
        if let Some(previous) = job.sections.last_mut()
            && previous.format == format
        {
            job.text.push_str(value);
            previous.byte_range.end = job.text.len();
        } else {
            job.append(value, 0.0, format);
        }
    }

    fn link(&mut self, ui: &mut Ui, node: &AstNode, style: InlineStyle) {
        let url = str_attr(node, &["url", "href", "target"]).unwrap_or_default();
        let label = plain_text(node);
        let label = if label.trim().is_empty() {
            url
        } else {
            label.as_ref()
        };
        let mut styled = if style.strong {
            self.strong_text(label)
        } else {
            RichText::new(label)
        };
        if style.italic {
            styled = styled.italics();
        }
        if style.strike {
            styled = styled.strikethrough();
        }
        if !ui.link(styled).clicked() {
            return;
        }
        if let Some(encoded) = url.strip_prefix('#') {
            if let Some(anchor) = decode_component(encoded) {
                self.pending_anchor = Some(anchor.to_lowercase());
                ui.ctx().request_repaint();
            }
        } else if let Some(action) = link_action(url, label) {
            self.actions.push(action);
        }
    }

    fn footnote_ref(&mut self, ui: &mut Ui, node: &AstNode) {
        let index = footnote_index(node);
        let response = ui.link(RichText::new(format!("[{index}]")).small());
        self.anchors
            .insert(format!("footnote-ref-{index}"), response.rect);
        if response.clicked() {
            self.pending_anchor = Some(format!("footnote-{index}"));
            ui.ctx().request_repaint();
        }
    }

    fn spoiler(&mut self, ui: &mut Ui, node: &AstNode) {
        let id = ui.next_auto_id();
        let open = ui.data(|data| data.get_temp::<bool>(id).unwrap_or_default());
        if open {
            ui.add(egui::Label::new(plain_text(node).into_owned()).wrap());
        } else if ui
            .add(egui::Button::new("[스포일러: 클릭하여 표시]"))
            .clicked()
        {
            ui.data_mut(|data| data.insert_temp(id, true));
        }
    }
}

fn flush_text(ui: &mut Ui, job: &mut LayoutJob) {
    if !job.text.is_empty() {
        ui.add(
            egui::Label::new(std::mem::take(job))
                .wrap()
                .selectable(true),
        );
    }
}

fn normalize_kind(kind: &str) -> Cow<'_, str> {
    let kind = kind.trim();
    if kind
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
    {
        Cow::Borrowed(kind)
    } else {
        Cow::Owned(kind.to_ascii_lowercase().replace(['-', ' '], "_"))
    }
}

fn attr<'a>(node: &'a AstNode, aliases: &[&str]) -> Option<&'a Value> {
    aliases
        .iter()
        .find_map(|name| node.attrs.get(*name).filter(|value| !value.is_null()))
}

fn map_str<'a>(map: &'a Map<String, Value>, aliases: &[&str]) -> Option<&'a str> {
    aliases
        .iter()
        .find_map(|name| map.get(*name).and_then(Value::as_str))
}

fn str_attr<'a>(node: &'a AstNode, aliases: &[&str]) -> Option<&'a str> {
    aliases.iter().find_map(|name| node.attr_str(name))
}

fn int_attr(node: &AstNode, aliases: &[&str]) -> Option<i64> {
    aliases.iter().find_map(|name| {
        node.attr_int(name)
            .or_else(|| node.attr_str(name)?.parse().ok())
    })
}

fn bool_attr(node: &AstNode, aliases: &[&str]) -> bool {
    aliases
        .iter()
        .find_map(|name| node.attr_bool(name))
        .unwrap_or(false)
}

fn plain_text(node: &AstNode) -> Cow<'_, str> {
    fn append(output: &mut String, nodes: &[AstNode], depth: usize) {
        for node in nodes {
            if node.children.is_empty() || depth >= MAX_DEPTH {
                if matches!(
                    normalize_kind(&node.kind).as_ref(),
                    "linebreak" | "softbreak" | "hardbreak"
                ) {
                    output.push('\n');
                } else {
                    output.push_str(&node.text);
                }
            } else {
                append(output, &node.children, depth + 1);
            }
        }
    }
    if node.children.is_empty() {
        Cow::Borrowed(&node.text)
    } else {
        let mut value = String::new();
        append(&mut value, &node.children, 0);
        Cow::Owned(value)
    }
}

fn heading_level(heading: &AstNode) -> i64 {
    int_attr(heading, &["level"]).unwrap_or(1).clamp(1, 6)
}

fn collect_headings<'a>(nodes: &'a [AstNode], output: &mut Vec<&'a AstNode>, depth: usize) {
    if depth >= MAX_DEPTH {
        return;
    }
    for node in nodes {
        if normalize_kind(&node.kind) == "heading" {
            output.push(node);
        } else {
            collect_headings(&node.children, output, depth + 1);
        }
    }
}

fn footnote_index(node: &AstNode) -> Cow<'_, str> {
    match attr(node, &["index", "key", "id"]) {
        Some(Value::Number(number)) => Cow::Owned(number.to_string()),
        Some(Value::String(value)) => Cow::Borrowed(value),
        _ if !node.text.is_empty() => Cow::Borrowed(&node.text),
        _ => Cow::Borrowed("?"),
    }
}

fn table_rows(node: &AstNode) -> Vec<&AstNode> {
    fn collect<'a>(nodes: &'a [AstNode], rows: &mut Vec<&'a AstNode>, depth: usize) {
        if depth >= MAX_DEPTH {
            return;
        }
        for node in nodes {
            match normalize_kind(&node.kind).as_ref() {
                "table_row" | "row" | "table_head" | "table_header" => rows.push(node),
                "table_body" | "tbody" | "thead" => collect(&node.children, rows, depth + 1),
                _ => {}
            }
        }
    }
    let mut rows = Vec::new();
    collect(&node.children, &mut rows, 0);
    rows
}

fn cell_span(cell: &AstNode) -> usize {
    int_attr(cell, &["colspan", "col_span"])
        .unwrap_or(1)
        .clamp(1, MAX_COLUMNS as i64) as usize
}

fn column_fractions(node: &AstNode, count: usize) -> Vec<f32> {
    let widths = attr(node, &["column_widths"]).and_then(Value::as_array);
    if let Some(widths) = widths.filter(|widths| widths.len() == count) {
        let widths: Vec<_> = widths
            .iter()
            .map(|value| value.as_f64().unwrap_or_default())
            .filter(|value| value.is_finite() && *value > 0.0)
            .collect();
        let sum: f64 = widths.iter().sum();
        if widths.len() == count && sum.is_finite() && sum > 0.0 {
            return widths.iter().map(|width| (width / sum) as f32).collect();
        }
    }
    vec![1.0 / count as f32; count]
}

fn literal_html(input: &str) -> Cow<'_, str> {
    const BREAKS: [&str; 3] = ["<br>", "<br/>", "<br />"];
    if !input.contains('<') {
        return Cow::Borrowed(input);
    }
    let mut output = String::with_capacity(input.len());
    let mut tail = input;
    while let Some(offset) = tail.find('<') {
        output.push_str(&tail[..offset]);
        tail = &tail[offset..];
        if let Some(pattern) = BREAKS
            .into_iter()
            .find(|pattern| prefix(tail, pattern).is_some())
        {
            output.push('\n');
            tail = &tail[pattern.len()..];
        } else {
            output.push('<');
            tail = &tail[1..];
        }
    }
    output.push_str(tail);
    Cow::Owned(output)
}

fn prefix<'a>(value: &'a str, pattern: &str) -> Option<&'a str> {
    let head = value.get(..pattern.len())?;
    if head.eq_ignore_ascii_case(pattern) {
        value.get(pattern.len()..)
    } else {
        None
    }
}

fn decode_component(encoded: &str) -> Option<Cow<'_, str>> {
    let mut bytes = encoded.as_bytes().iter();
    while let Some(byte) = bytes.next() {
        if *byte == b'%'
            && !(bytes.next().is_some_and(u8::is_ascii_hexdigit)
                && bytes.next().is_some_and(u8::is_ascii_hexdigit))
        {
            return None;
        }
    }
    let decoded = percent_decode_str(encoded).decode_utf8().ok()?;
    (!decoded.is_empty() && !decoded.chars().any(char::is_control)).then_some(decoded)
}

fn document_slug(encoded: &str) -> Option<String> {
    let slug = decode_component(encoded)?;
    (!slug.trim().is_empty() && !matches!(slug.as_ref(), "." | "..") && !slug.contains(['/', '\\']))
        .then(|| slug.into_owned())
}

fn safe_asset_path(path: &str, directory: &str) -> bool {
    let path = path.strip_prefix('/').unwrap_or(path);
    let Some((prefix, tail)) = path.split_once('/') else {
        return false;
    };
    prefix.eq_ignore_ascii_case(directory)
        && tail.split('/').all(|part| document_slug(part).is_some())
}

fn local_image_source(path: &str) -> bool {
    safe_asset_path(path, "img")
}

fn valid_youtube_id(value: &str) -> bool {
    value.len() == 11
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn link_action(url: &str, fallback_label: &str) -> Option<RenderAction> {
    if let Some(encoded) = prefix(url, "/doc/") {
        return document_slug(encoded).map(RenderAction::OpenDocument);
    }
    if let Some(encoded) = prefix(url, "/tag/") {
        return decode_component(encoded).map(|value| RenderAction::OpenTag(value.into_owned()));
    }
    if url.eq_ignore_ascii_case("/new") || prefix(url, "/new?").is_some() {
        let mut decoded = None;
        if let Some(query) = prefix(url, "/new?") {
            for (key, value) in query.split('&').filter_map(|pair| pair.split_once('=')) {
                if decode_component(key).is_some_and(|key| key.eq_ignore_ascii_case("title")) {
                    let value = value.replace('+', " ");
                    decoded = Some(decode_component(&value)?.into_owned());
                    break;
                }
            }
        }
        let title = decoded.unwrap_or_else(|| fallback_label.to_owned());
        return (!title.chars().any(char::is_control)).then_some(RenderAction::NewDocument(title));
    }
    if safe_asset_path(url, "file") {
        return Some(RenderAction::DownloadFile(
            url.trim_start_matches('/').to_owned(),
        ));
    }
    external_url(url).map(RenderAction::OpenExternal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_position(shape: &egui::Shape, target: &str) -> Option<egui::Pos2> {
        match shape {
            egui::Shape::Text(text) if text.galley.text() == target => {
                Some(text.pos + text.galley.size() * 0.5)
            }
            egui::Shape::Vec(shapes) => {
                shapes.iter().find_map(|shape| text_position(shape, target))
            }
            _ => None,
        }
    }

    fn native_fixture() -> Vec<AstNode> {
        let fixture =
            include_str!("../../../PersonalWikiClient.SmokeTests/native-renderer-fixture.json");
        let mut document: Value = serde_json::from_str(fixture).unwrap();
        serde_json::from_value(document["ast"].take()).unwrap()
    }

    #[test]
    fn renders_existing_native_fixture_without_network_or_html_engine() {
        let nodes = native_fixture();
        let mut renderer = NativeRenderer::default();
        egui::__run_test_ui(|ui| {
            let actions = renderer.show(ui, &nodes, |_| ImageState::Failed);
            assert!(actions.is_empty());
            assert!(ui.min_rect().height() > 300.0);
        });
    }

    #[test]
    fn interprets_legacy_native_links_and_rejects_unusable_targets() {
        assert_eq!(
            link_action("/doc/%ED%95%9C%EA%B8%80", ""),
            Some(RenderAction::OpenDocument("한글".into()))
        );
        assert_eq!(
            link_action("/new?title=%EC%83%88+%EB%AC%B8%EC%84%9C", ""),
            Some(RenderAction::NewDocument("새 문서".into()))
        );
        assert_eq!(
            link_action("/file/20260922/report%20final.pdf", ""),
            Some(RenderAction::DownloadFile(
                "file/20260922/report%20final.pdf".into()
            ))
        );
        assert_eq!(
            link_action("https%3A%2F%2Fexample.com%2Fcanonical", ""),
            Some(RenderAction::OpenExternal(
                "https://example.com/canonical".into()
            ))
        );
        for target in [
            "/doc/%ZZ",
            "/doc/%00",
            "/doc/%2e%2e",
            "/doc/a%2Fb",
            "/new?title=%00",
            "/file/%2E%2E/report.pdf",
            "ms-settings:privacy",
            "file:///example",
            "#heading",
        ] {
            assert_eq!(link_action(target, "label"), None, "{target}");
        }
        assert!(local_image_source("/img/date/pretty%20picture.webp"));
        assert_eq!(
            literal_html("a<BR />b<script>alert(1)</script>"),
            "a\nb<script>alert(1)</script>"
        );
    }

    #[test]
    fn keeps_custom_column_widths_and_header_spanning() {
        let nodes = native_fixture();
        let table = nodes.iter().find(|node| node.kind == "table").unwrap();
        let rows = table_rows(table);
        assert_eq!(cell_span(&rows[0].children[0]), 2);
        let fractions = column_fractions(table, 2);
        assert!((fractions[0] - 1.0 / 3.0).abs() < 0.00001);
        assert!((fractions[1] - 2.0 / 3.0).abs() < 0.00001);
        assert_eq!(str_attr(&rows[1].children[0], &["align"]), Some("center"));
        assert_eq!(str_attr(&rows[1].children[1], &["align"]), Some("right"));
    }

    #[test]
    fn row_spanning_cell_keeps_its_columns_and_has_one_border() {
        let nodes: Vec<AstNode> = serde_json::from_value(serde_json::json!([{
            "type": "table",
            "attrs": {"column_widths": [1, 2, 3]},
            "children": [
                {"type":"table_head", "children":[
                    {"type":"table_cell", "text":"Merged", "attrs":{"colspan":2, "rowspan":3}},
                    {"type":"table_cell", "text":"Right A"}
                ]},
                {"type":"table_row", "children":[{"type":"table_cell", "text":"Right B"}]},
                {"type":"table_row", "children":[{"type":"table_cell", "text":"Right C"}]},
                {"type":"table_row", "children":[
                    {"type":"table_cell", "text":"New", "attrs":{"colspan":2}},
                    {"type":"table_cell", "text":"Right D"}
                ]}
            ]
        }]))
        .unwrap();
        let ctx = egui::Context::default();
        let mut renderer = NativeRenderer::default();
        let output = ctx.run_ui(
            egui::RawInput {
                screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), vec2(640.0, 320.0))),
                ..Default::default()
            },
            |ui| {
                renderer.show(ui, &nodes, |_| ImageState::Failed);
            },
        );
        let position = |label| {
            output
                .shapes
                .iter()
                .find_map(|shape| text_position(&shape.shape, label))
                .unwrap()
        };
        let merged = position("Merged");
        let right = ["Right A", "Right B", "Right C", "Right D"].map(position);
        let new = position("New");
        assert!(
            right
                .windows(2)
                .all(|pair| { (pair[0].x - pair[1].x).abs() < 4.0 && pair[0].y < pair[1].y }),
            "{right:?}"
        );
        assert!(new.x < right[3].x && (new.y - right[3].y).abs() < 1.0);
        assert!(output.shapes.iter().any(|shape| {
            matches!(&shape.shape, egui::Shape::Rect(rect) if rect.stroke.width > 0.0
                && rect.rect.contains(merged)
                && rect.rect.contains(pos2(merged.x, right[2].y))
                && rect.rect.right() < right[2].x
                && rect.rect.bottom() < new.y)
        }));
    }

    #[test]
    fn cached_offscreen_blocks_preserve_scroll_extent() {
        let mut nodes: Vec<AstNode> = (0..180)
            .map(|row| AstNode {
                kind: "paragraph".into(),
                text: format!(
                    "Document line {row} with ordinary Markdown content for the viewport."
                ),
                attrs: Map::new(),
                children: Vec::new(),
            })
            .collect();
        nodes.push(AstNode {
            kind: "image".into(),
            text: "/img/below-the-viewport.png".into(),
            attrs: Map::new(),
            children: Vec::new(),
        });
        let context = egui::Context::default();
        let mut renderer = NativeRenderer::default();
        let mut heights = Vec::new();
        let mut visible_images = 0;
        for _ in 0..4 {
            let input = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), vec2(720.0, 420.0))),
                ..Default::default()
            };
            let _ = context.run_ui(input, |ui| {
                let output = egui::ScrollArea::vertical().animated(false).show(ui, |ui| {
                    renderer.show(ui, &nodes, |_| {
                        visible_images += 1;
                        ImageState::Failed
                    });
                });
                heights.push(output.content_size.y);
            });
        }
        assert!(heights[3] > 2500.0, "{heights:?}");
        assert!((heights[3] - heights[2]).abs() <= 1.0, "{heights:?}");
        assert_eq!(visible_images, 0);
    }

    #[test]
    fn native_link_widgets_dispatch_clicks_in_paragraphs_and_callouts() {
        let nodes: Vec<AstNode> = serde_json::from_value(serde_json::json!([
            {
                "type": "paragraph",
                "children": [{"type":"link", "text":"Open note", "attrs":{"url":"/doc/note"}}]
            },
            {
                "type": "callout",
                "text": "First callout line\n[[Another note|Open callout link]]",
                "attrs": {"level":"info"},
                "children": [
                    {"type":"text", "text":"First callout line"},
                    {"type":"linebreak"},
                    {"type":"link", "attrs":{"url":"/doc/another-note"}, "children":[
                        {"type":"text", "text":"Open callout link"}
                    ]}
                ]
            }
        ]))
        .unwrap();
        let root = Rect::from_min_size(pos2(0.0, 0.0), vec2(640.0, 320.0));
        let ctx = egui::Context::default();
        let mut renderer = NativeRenderer::default();
        let input = |events| egui::RawInput {
            screen_rect: Some(root),
            events,
            ..Default::default()
        };
        let first = ctx.run_ui(input(Vec::new()), |ui| {
            renderer.show(ui, &nodes, |_| ImageState::Failed);
        });
        let position = |text| {
            first
                .shapes
                .iter()
                .find_map(|shape| text_position(&shape.shape, text))
                .unwrap()
        };
        let callout_link = position("Open callout link");
        assert!(callout_link.y > position("First callout line").y);
        let mut actions = Vec::new();
        for position in [position("Open note"), callout_link] {
            for pressed in [true, false] {
                let events = vec![
                    egui::Event::PointerMoved(position),
                    egui::Event::PointerButton {
                        pos: position,
                        button: egui::PointerButton::Primary,
                        pressed,
                        modifiers: egui::Modifiers::NONE,
                    },
                ];
                let _ = ctx.run_ui(input(events), |ui| {
                    actions.extend(renderer.show(ui, &nodes, |_| ImageState::Failed));
                });
            }
        }
        assert_eq!(
            actions,
            [
                RenderAction::OpenDocument("note".into()),
                RenderAction::OpenDocument("another-note".into()),
            ]
        );
    }

    #[test]
    fn mixed_document_stays_compact_in_tall_reader_viewport() {
        let nodes: Vec<AstNode> = serde_json::from_value(serde_json::json!([
            {"type":"heading","text":"Fixture heading","attrs":{"level":1}},
            {"type":"paragraph","children":[{"type":"text","text":"Ordinary paragraph"}]},
            {"type":"paragraph","children":[{"type":"link","text":"Open reference","attrs":{"url":"/doc/note"}}]},
            {"type":"table","children":[{"type":"table_row","children":[{
                "type":"table_cell","children":[{"type":"text","text":"Cell text"}]
            }]}]},
            {"type":"image","attrs":{"url":"/img/test.png","alt":"Image caption","width":120,"height":64}},
            {"type":"paragraph","children":[{"type":"text","text":"After image"}]}
        ])).unwrap();
        let viewport = Rect::from_min_size(egui::Pos2::ZERO, vec2(840.0, 960.0));
        let ctx = egui::Context::default();
        let mut renderer = NativeRenderer::default();
        let output = ctx.run_ui(
            egui::RawInput {
                screen_rect: Some(viewport),
                ..Default::default()
            },
            |ui| {
                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        renderer.show(ui, &nodes, |_| ImageState::Failed);
                    });
            },
        );
        let labels = [
            "Fixture heading",
            "Ordinary paragraph",
            "Open reference",
            "Cell text",
            "Image caption",
            "After image",
        ];
        let positions: Vec<_> = labels
            .iter()
            .map(|label| {
                output
                    .shapes
                    .iter()
                    .find_map(|shape| text_position(&shape.shape, label))
                    .unwrap_or_else(|| panic!("expected to see {label} within the first viewport"))
                    .y
            })
            .collect();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "{positions:?}"
        );
        assert!(positions[1] - positions[0] < 65.0, "{positions:?}");
        assert!(positions[5] - positions[0] < 250.0, "{positions:?}");
    }

    #[test]
    fn omitted_image_axis_fits_decoded_aspect_in_reader_layout() {
        let natural = Some(vec2(200.0, 90.0));
        let height_only = ImageBox {
            width: None,
            height: Some(90.0),
        };
        let fixed = ImageBox {
            width: Some(200.0),
            height: Some(315.0),
        };
        assert_eq!(height_only.size(natural, 800.0), vec2(200.0, 90.0));
        assert_eq!(fixed.size(natural, 800.0), vec2(200.0, 315.0));

        let nodes: Vec<AstNode> = serde_json::from_value(serde_json::json!([
            {"type":"paragraph","children":[{"type":"text","text":"Before image"}]},
            {"type":"image","attrs":{"url":"/img/wide.png","alt":"Wide image","width":200}},
            {"type":"paragraph","children":[{"type":"text","text":"After image"}]}
        ]))
        .unwrap();
        let ctx = egui::Context::default();
        let mut renderer = NativeRenderer::default();
        let viewport = Rect::from_min_size(egui::Pos2::ZERO, vec2(840.0, 600.0));
        let measure = |renderer: &mut NativeRenderer, ready| {
            let output = ctx.run_ui(
                egui::RawInput {
                    screen_rect: Some(viewport),
                    ..Default::default()
                },
                |ui| {
                    renderer.show(ui, &nodes, |_| {
                        if ready {
                            ImageState::Ready(TextureId::User(1), natural.unwrap())
                        } else {
                            ImageState::Loading
                        }
                    });
                },
            );
            let position = |label| {
                output
                    .shapes
                    .iter()
                    .find_map(|shape| text_position(&shape.shape, label))
                    .unwrap()
                    .y
            };
            position("After image") - position("Before image")
        };
        let ready_extent = measure(&mut renderer, true);
        assert!((90.0..145.0).contains(&ready_extent), "{ready_extent}");
        let retained_extent = measure(&mut renderer, false);
        assert!((ready_extent - retained_extent).abs() <= 1.0);
    }
}
