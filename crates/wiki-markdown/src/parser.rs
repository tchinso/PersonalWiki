use std::{borrow::Cow, collections::HashMap, ops::Range, rc::Rc, sync::LazyLock};

use pulldown_cmark::{BrokenLink, CodeBlockKind, CowStr, Event, LinkType, Parser, Tag};
use regex::Regex;
use serde_json::json;

use crate::syntax::{Cell, Extension, OPTIONS, Prepared, Replacement, Table, escaped};
use crate::{
    AstNode, NodeKind as K, RenderContext, TextGroup, encode_url, escape_url, external_wiki_target,
    file_wiki_target, normalized_label, quote_path, toc_level,
};

// Keep fragments in a paragraph. The prefix is punctuation so a leading
// delimiter retains its normal flanking behavior before a label or link.
const INLINE_PREFIX: char = ',';
const MAX_CONTAINER_DEPTH: usize = 20;
const MAX_NODE_DEPTH: usize = 64;

struct Span {
    node: AstNode,
    range: Range<usize>,
    inline: bool,
}

impl Span {
    fn new(node: AstNode, range: Range<usize>, inline: bool) -> Self {
        Self {
            node,
            range,
            inline,
        }
    }
}

struct Frame {
    span: Span,
    parts: Vec<Span>,
}

impl Frame {
    fn new(node: AstNode, range: Range<usize>, inline: bool) -> Self {
        Self {
            span: Span::new(node, range, inline),
            parts: Vec::new(),
        }
    }
}

#[derive(Clone)]
struct LinkReference {
    destination: String,
    title: String,
}

pub(super) struct DocumentParser<'a> {
    context: &'a RenderContext<'a>,
    templates: HashMap<String, Rc<str>>,
    link_references: Rc<HashMap<String, LinkReference>>,
    footnotes: HashMap<String, Rc<str>>,
    note_indexes: HashMap<String, usize>,
}

impl<'a> DocumentParser<'a> {
    pub(super) fn new(context: &'a RenderContext<'a>) -> Self {
        Self {
            context,
            templates: HashMap::new(),
            link_references: Rc::default(),
            footnotes: HashMap::new(),
            note_indexes: HashMap::new(),
        }
    }

    pub(super) fn parse(&mut self, source: &str) -> Vec<AstNode> {
        let source = normalized(source);
        let mut nodes = self.parse_inner(&source, true, false, true, 0);
        let mut referenced: Vec<_> = self
            .note_indexes
            .iter()
            .filter_map(|(key, &index)| {
                self.footnotes
                    .get(key)
                    .cloned()
                    .map(|body| (key.clone(), index, body))
            })
            .collect();
        referenced.sort_unstable_by_key(|(_, index, _)| *index);
        if !referenced.is_empty() {
            let notes = referenced
                .into_iter()
                .map(|(key, index, body)| {
                    AstNode::new(K::FootnoteItem)
                        .attrs(json!({"key": key, "index": index}))
                        .children(self.footnote_children(&body))
                })
                .collect();
            nodes.push(AstNode::new(K::Footnotes).children(notes));
        }
        nodes
    }

    fn inline(
        &mut self,
        source: &str,
        allow_templates: bool,
        bare_links: bool,
        depth: usize,
    ) -> Vec<AstNode> {
        if depth >= MAX_NODE_DEPTH {
            return vec![AstNode::text(K::Text, source)];
        }
        let source = format!("{INLINE_PREFIX}{source}\n");
        let mut parsed = self.parse_inner(&source, allow_templates, true, bare_links, depth);
        if parsed.len() == 1 && parsed[0].kind == K::Paragraph {
            let mut children = parsed.remove(0).children;
            if let Some(text) = children.first_mut().filter(|node| node.kind == K::Text) {
                if text.text.starts_with(INLINE_PREFIX) {
                    text.text.drain(..INLINE_PREFIX.len_utf8());
                    if text.text.is_empty() {
                        children.remove(0);
                    }
                }
            }
            return children;
        }
        vec![AstNode::text(
            K::Text,
            source
                .strip_prefix(INLINE_PREFIX)
                .unwrap_or(&source)
                .trim_end_matches('\n'),
        )]
    }

    fn parse_inner(
        &mut self,
        source: &str,
        allow_templates: bool,
        inline_only: bool,
        bare_links: bool,
        depth: usize,
    ) -> Vec<AstNode> {
        let Prepared {
            source,
            block_prefix,
            inline_prefix,
            mut replacements,
        } = Prepared::new(
            source,
            allow_templates,
            inline_only,
            bare_links,
            self.context.list_tag_documents,
            &mut self.footnotes,
        );
        let mut stack: Vec<Frame> = Vec::new();
        let mut roots = Vec::new();
        let mut container_depth = 0;
        let mut skipped = 0;
        let inherited_links = Rc::clone(&self.link_references);
        let callback = move |broken: BrokenLink<'_>| {
            inherited_links
                .get(&normalized_label(&broken.reference))
                .map(|link| {
                    (
                        CowStr::from(link.destination.clone()),
                        CowStr::from(link.title.clone()),
                    )
                })
        };
        let parser = Parser::new_with_broken_link_callback(&source, OPTIONS, Some(callback));
        for (label, definition) in parser.reference_definitions().iter() {
            Rc::make_mut(&mut self.link_references)
                .entry(normalized_label(label))
                .or_insert_with(|| {
                    let title = definition
                        .title
                        .as_ref()
                        .map(|title| {
                            quoted_title(&source[definition.span.clone()])
                                .unwrap_or_else(|| title.to_string())
                        })
                        .unwrap_or_default();
                    LinkReference {
                        destination: definition.dest.to_string(),
                        title,
                    }
                });
        }
        let mut events = parser.into_offset_iter();
        while let Some((event, range)) = events.next() {
            if skipped > 0 {
                match event {
                    Event::Start(_) => skipped += 1,
                    Event::End(_) => skipped -= 1,
                    _ => {}
                }
                continue;
            }
            let push = |stack: &mut Vec<Frame>, roots: &mut Vec<Span>, span| {
                stack
                    .last_mut()
                    .map(|frame| &mut frame.parts)
                    .unwrap_or(roots)
                    .push(span);
            };
            match event {
                Event::Start(tag) => {
                    let raw = &source[range.clone()];
                    let container = matches!(tag, Tag::List(_) | Tag::BlockQuote(_));
                    if depth + stack.len() >= MAX_NODE_DEPTH
                        || (container && container_depth >= MAX_CONTAINER_DEPTH)
                    {
                        let restored = restore_source(
                            raw.trim_end_matches('\n'),
                            &inline_prefix,
                            &replacements,
                        );
                        let text = AstNode::text(K::Text, restored);
                        let (node, inline) = if container {
                            (AstNode::new(K::Paragraph).children(vec![text]), false)
                        } else {
                            (text, true)
                        };
                        push(&mut stack, &mut roots, Span::new(node, range, inline));
                        skipped = 1;
                        continue;
                    }
                    let link_definition = match &tag {
                        Tag::Link { id, .. } | Tag::Image { id, .. } if !id.is_empty() => events
                            .reference_definitions()
                            .get(id)
                            .map(|definition| &source[definition.span.clone()]),
                        _ => None,
                    };
                    let frame = start_frame(tag, raw, link_definition, range, container_depth);
                    if matches!(frame.span.node.kind, K::List | K::BlockQuote) {
                        container_depth += 1;
                    }
                    stack.push(frame);
                }
                Event::End(_) => {
                    let Some(frame) = stack.pop() else { continue };
                    let mut span = finish_frame(frame, &source);
                    match span.node.kind {
                        K::List | K::BlockQuote => container_depth -= 1,
                        K::Html if !span.node.boolean("inline") => {
                            if let Some(id) = span
                                .node
                                .text
                                .trim()
                                .strip_prefix(&block_prefix)
                                .and_then(|m| m.strip_suffix("-->"))
                                .and_then(|m| m.parse::<usize>().ok())
                            {
                                if let Some(extension) = replacements
                                    .get_mut(id)
                                    .and_then(|replacement| replacement.extension.take())
                                {
                                    span.node = self.extension(
                                        extension,
                                        allow_templates,
                                        depth + stack.len(),
                                    );
                                }
                            }
                        }
                        _ => {}
                    }
                    push(&mut stack, &mut roots, span);
                }
                Event::Text(text) => {
                    let mut range = range;
                    let mut text = text.as_ref();
                    let escape = text
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_punctuation)
                        && escaped(&source, range.start);
                    if escape {
                        let node = AstNode::text(K::Text, &text[..1]).text_group(TextGroup::Escape);
                        let parts = stack
                            .last_mut()
                            .map(|frame| &mut frame.parts)
                            .unwrap_or(&mut roots);
                        if let Some(prior) = parts.last_mut().filter(|span| {
                            span.node.text_group == TextGroup::Escape
                                && span.range.end + 1 == range.start
                        }) {
                            prior.node.text.push_str(&node.text);
                            prior.range.end = range.start + 1;
                        } else {
                            parts.push(Span::new(node, range.start..range.start + 1, true));
                        }
                        text = &text[1..];
                        range.start += 1;
                    }
                    let raw = &source[range.clone()];
                    let raw_text = if RAW_ENTITY.is_match(raw) { raw } else { text };
                    if !raw_text.contains(&inline_prefix) {
                        if !raw_text.is_empty() {
                            push(
                                &mut stack,
                                &mut roots,
                                Span::new(AstNode::text(K::Text, raw_text), range, true),
                            );
                        }
                        continue;
                    }
                    for part in marked_text(raw_text, &inline_prefix) {
                        let node = match part {
                            MarkedText::Text(text) => AstNode::text(K::Text, text),
                            MarkedText::Extension(id) => {
                                let Some(extension) = replacements
                                    .get_mut(id)
                                    .and_then(|replacement| replacement.extension.take())
                                else {
                                    continue;
                                };
                                self.extension(extension, allow_templates, depth + stack.len())
                            }
                        };
                        push(&mut stack, &mut roots, Span::new(node, range.clone(), true));
                    }
                }
                Event::Html(html) => {
                    push(
                        &mut stack,
                        &mut roots,
                        Span::new(AstNode::text(K::Text, html.as_ref()), range, true),
                    );
                }
                Event::InlineHtml(html) => {
                    push(
                        &mut stack,
                        &mut roots,
                        Span::new(raw_html(html.as_ref(), true), range, true),
                    );
                }
                Event::Code(text) => push(
                    &mut stack,
                    &mut roots,
                    Span::new(AstNode::text(K::Codespan, text.as_ref()), range, true),
                ),
                Event::SoftBreak => push(
                    &mut stack,
                    &mut roots,
                    Span::new(AstNode::new(K::Softbreak), range, true),
                ),
                Event::HardBreak => push(
                    &mut stack,
                    &mut roots,
                    Span::new(AstNode::new(K::Linebreak), range, true),
                ),
                Event::Rule => push(
                    &mut stack,
                    &mut roots,
                    Span::new(AstNode::new(K::ThematicBreak), range, false),
                ),
                Event::TaskListMarker(checked) => {
                    if let Some(item) = stack
                        .iter_mut()
                        .rev()
                        .find(|frame| frame.span.node.kind == K::ListItem)
                    {
                        item.span.node.kind = K::TaskListItem;
                        item.span.node.set("checked", checked);
                    }
                }
                _ => {}
            }
        }
        block_parts(roots, &source, 0..source.len(), K::Paragraph, true)
    }

    fn extension(&mut self, extension: Extension, allow_templates: bool, depth: usize) -> AstNode {
        match extension {
            Extension::Callout(mut node) => {
                for (index, line) in node.text.split('\n').enumerate() {
                    if index > 0 {
                        node.children.push(AstNode::new(K::Linebreak));
                    }
                    node.children
                        .extend(self.inline(line, allow_templates, true, depth + 1));
                }
                node
            }
            Extension::Embed(node) => node,
            Extension::Template {
                reference,
                inline,
                folded,
            } => {
                if !folded {
                    if let Some(max_level) = toc_level(&reference) {
                        return AstNode::new(K::Toc)
                            .attrs(json!({"max_level": max_level, "inline": inline}));
                    }
                }
                let content = self.template_body(&reference);
                let children = self.parse_inner(&content, false, false, true, depth + 1);
                AstNode::new(K::Template)
                    .attrs(json!({"ref": reference, "inline": inline, "folded": folded}))
                    .children(children)
            }
            Extension::Formatted { kind, source } => {
                AstNode::new(kind).children(self.inline(&source, allow_templates, true, depth + 1))
            }
            Extension::WikiLink { target, label } => {
                let (url, kind) = if file_wiki_target(&target) {
                    let relative = target[5..]
                        .trim_start_matches(['/', '\\'])
                        .replace('\\', "/");
                    if relative.is_empty() {
                        return AstNode::text(K::Text, label);
                    }
                    (format!("/file/{}", quote_path(&relative)), "file")
                } else if external_wiki_target(&target) {
                    (escape_url(&target), "external")
                } else if let Some(slug) =
                    (self.context.resolve_doc_reference)(&target).filter(|slug| !slug.is_empty())
                {
                    (format!("/doc/{}", quote_path(&slug)), "wiki")
                } else {
                    (
                        format!("/new?title={}", quote_path(&target)),
                        "new_document",
                    )
                };
                let children = self.inline(&label, allow_templates, true, depth + 1);
                AstNode::new(K::Link)
                    .attrs(json!({"url": url, "kind": kind, "target": target}))
                    .children(children)
            }
            Extension::WebLink(source) => {
                let url = escape_url(&source);
                AstNode::new(K::Link)
                    .attrs(json!({"url": url}))
                    .children(vec![AstNode::text(K::Text, source)])
            }
            Extension::FootnoteReference(key) => self.footnote_reference(key),
            Extension::UnresolvedFootnote(source) => {
                AstNode::text(K::Text, source).text_group(TextGroup::Start)
            }
            Extension::Table(table) => self.table(table, allow_templates, depth),
        }
    }

    fn footnote_reference(&mut self, key: String) -> AstNode {
        let count = self.note_indexes.len() + 1;
        let index = *self.note_indexes.entry(key.clone()).or_insert(count);
        AstNode::text(K::FootnoteRef, key).attrs(json!({"index": index}))
    }

    fn footnote_children(&mut self, body: &str) -> Vec<AstNode> {
        let Some(continuation) = body.lines().skip(1).find(|line| !line.is_empty()) else {
            let mut inline = self.inline(body.trim(), true, true, 0);
            if inline.is_empty() {
                inline.push(AstNode::text(K::Text, ""));
            }
            return vec![AstNode::new(K::Paragraph).children(inline)];
        };
        let indentation = continuation
            .chars()
            .take_while(|c| c.is_whitespace())
            .count();
        let mut unindented = String::with_capacity(body.len());
        for line in body.split_inclusive('\n') {
            let leading = line.bytes().take_while(|&b| b == b' ').count();
            unindented.push_str(if leading >= indentation {
                &line[leading..]
            } else {
                line
            });
        }
        let source = normalized(unindented.trim());
        self.parse_inner(&source, true, false, true, 0)
    }

    fn template_body(&mut self, reference: &str) -> Rc<str> {
        let Some(slug) =
            (self.context.resolve_doc_reference)(reference).filter(|slug| !slug.is_empty())
        else {
            return format!("\n\n> [Missing template: {reference}]\n\n").into();
        };
        if let Some(content) = self.templates.get(&slug) {
            return content.clone();
        }
        let Some(content) = (self.context.read_document)(&slug) else {
            return format!("\n\n> [Missing template file: {reference}]\n\n").into();
        };
        let content: Rc<str> = Rc::from(normalized(&content).as_ref());
        self.templates.insert(slug, content.clone());
        content
    }

    fn table(&mut self, table: Table, allow_templates: bool, depth: usize) -> AstNode {
        let mut parse_cells = |cells: Vec<Cell>, head| {
            cells
                .into_iter()
                .map(|cell| {
                    let mut node = AstNode::new(K::TableCell)
                        .attrs(json!({"align": cell.alignment, "head": head}))
                        .children(self.inline(&cell.text, allow_templates, true, depth + 1));
                    if cell.colspan > 1 {
                        node.set("colspan", cell.colspan);
                    }
                    if cell.rowspan > 1 {
                        node.set("rowspan", cell.rowspan);
                    }
                    node
                })
                .collect()
        };
        let header = AstNode::new(K::TableHead).children(parse_cells(table.header, true));
        let rows = table
            .rows
            .into_iter()
            .map(|row| AstNode::new(K::TableRow).children(parse_cells(row, false)))
            .collect();
        let mut node = AstNode::new(K::Table)
            .children(vec![header, AstNode::new(K::TableBody).children(rows)]);
        if let Some(widths) = table.column_widths {
            node.set("column_widths", json!(widths));
        }
        node
    }
}

fn normalized(source: &str) -> Cow<'_, str> {
    let mut source = if source.contains('\r') {
        source.replace("\r\n", "\n").replace('\r', "\n")
    } else if source.ends_with('\n') {
        return Cow::Borrowed(source);
    } else {
        let mut copy = String::with_capacity(source.len() + 1);
        copy.push_str(source);
        copy
    };
    if !source.ends_with('\n') {
        source.push('\n');
    }
    Cow::Owned(source)
}

static RAW_ENTITY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^&(?:#[0-9]+|#[xX][0-9a-fA-F]+|[A-Za-z][A-Za-z0-9]+);$").unwrap()
});

enum MarkedText<'a> {
    Text(&'a str),
    Extension(usize),
}

fn marked_text<'a>(mut text: &'a str, prefix: &str) -> Vec<MarkedText<'a>> {
    let mut parts = Vec::new();
    while let Some((before, marker)) = text.split_once(prefix) {
        let Some((id, after)) = marker.split_once('\u{e001}') else {
            break;
        };
        let Ok(id) = id.parse() else { break };
        if !before.is_empty() {
            parts.push(MarkedText::Text(before));
        }
        parts.push(MarkedText::Extension(id));
        text = after;
    }
    if !text.is_empty() {
        parts.push(MarkedText::Text(text));
    }
    parts
}

fn restore_source<'a>(raw: &'a str, prefix: &str, replacements: &[Replacement]) -> Cow<'a, str> {
    if !raw.contains(prefix) {
        return Cow::Borrowed(raw);
    }
    let mut restored = String::with_capacity(raw.len());
    for part in marked_text(raw, prefix) {
        match part {
            MarkedText::Text(text) => restored.push_str(text),
            MarkedText::Extension(id) => {
                if let Some(replacement) = replacements.get(id) {
                    restored.push_str(&replacement.original);
                }
            }
        }
    }
    Cow::Owned(restored)
}

fn raw_html(html: &str, inline: bool) -> AstNode {
    AstNode::text(K::Html, html)
        .attrs(json!({"inline": inline, "trusted": false, "render_mode": "literal"}))
}

fn start_frame(
    tag: Tag<'_>,
    raw: &str,
    link_definition: Option<&str>,
    range: Range<usize>,
    depth: usize,
) -> Frame {
    let (node, inline) = match tag {
        Tag::Paragraph => (AstNode::new(K::Paragraph), false),
        Tag::Heading { level, .. } => {
            let style = if raw.lines().count() == 1
                || raw.trim_start_matches([' ', '>']).starts_with('#')
            {
                "atx"
            } else {
                "setext"
            };
            (
                AstNode::new(K::Heading).attrs(json!({"level": level as u8, "style": style})),
                false,
            )
        }
        Tag::BlockQuote(_) => (AstNode::new(K::BlockQuote), false),
        Tag::CodeBlock(code) => {
            let node = match code {
                CodeBlockKind::Indented => {
                    AstNode::new(K::BlockCode).attrs(json!({"style": "indent"}))
                }
                CodeBlockKind::Fenced(info) => {
                    let mut node = AstNode::new(K::BlockCode).attrs(json!({"style": "fenced"}));
                    if !info.is_empty() {
                        let line = raw
                            .lines()
                            .next()
                            .unwrap_or_default()
                            .trim_start_matches([' ', '\t', '>']);
                        let source_info = line
                            .chars()
                            .next()
                            .filter(|c| matches!(*c, '\x60' | '~'))
                            .map(|fence| {
                                unescape_punctuation(line.trim_start_matches(fence).trim())
                            })
                            .unwrap_or_else(|| info.to_string());
                        node.set("info", source_info);
                    }
                    node
                }
            };
            (node, false)
        }
        Tag::HtmlBlock => (raw_html("", false), false),
        Tag::List(start) => {
            let mut node = AstNode::new(K::List);
            let marker = raw
                .trim_start_matches([' ', '\t', '>'])
                .trim_start_matches(|c: char| c.is_ascii_digit());
            let bullet = marker
                .chars()
                .next()
                .filter(|c| matches!(c, '-' | '*' | '+' | '.' | ')'))
                .unwrap_or('-');
            node.set("bullet", bullet.to_string());
            node.set("depth", depth);
            node.set("ordered", start.is_some());
            if let Some(start) = start.filter(|&start| start != 1) {
                node.set("start", start);
            }
            (node, false)
        }
        Tag::Item => (AstNode::new(K::ListItem), false),
        Tag::Emphasis => (AstNode::new(K::Emphasis), true),
        Tag::Strong => (AstNode::new(K::Strong), true),
        Tag::Strikethrough => (AstNode::new(K::Strikethrough), true),
        Tag::Link {
            link_type,
            dest_url,
            title,
            ..
        }
        | Tag::Image {
            link_type,
            dest_url,
            title,
            ..
        } => {
            let kind = if raw.starts_with("![") {
                K::Image
            } else {
                K::Link
            };
            let url = match link_type {
                LinkType::Email => format!("mailto:{}", escape_url(&dest_url)),
                LinkType::Autolink => escape_url(raw.trim_start_matches('<').trim_end_matches('>')),
                _ => encode_url(&dest_url),
            };
            let mut node = AstNode::new(kind).attrs(json!({"url": url}));
            if !title.is_empty() {
                let link_source = if link_type == LinkType::Inline {
                    raw.strip_suffix(')')
                } else {
                    link_definition
                };
                let original_title = link_source
                    .and_then(quoted_title)
                    .unwrap_or_else(|| title.to_string());
                node.set("title", original_title);
            } else if matches!(
                link_type,
                LinkType::Reference
                    | LinkType::Collapsed
                    | LinkType::Shortcut
                    | LinkType::ReferenceUnknown
                    | LinkType::CollapsedUnknown
                    | LinkType::ShortcutUnknown
            ) {
                node.set("title", serde_json::Value::Null);
            }
            (node, true)
        }
        _ => (AstNode::new(K::BlockText), false),
    };
    Frame::new(node, range, inline)
}

fn quoted_title(source: &str) -> Option<String> {
    let source = source.trim_end();
    let close = source.chars().next_back()?;
    let open = match close {
        '\'' | '"' => close,
        ')' => '(',
        _ => return None,
    };
    let end = source.len() - 1;
    let (start, _) = source[..end]
        .char_indices()
        .rev()
        .find(|&(offset, c)| c == open && !escaped(source, offset))?;
    if !source[..start]
        .chars()
        .next_back()
        .is_some_and(char::is_whitespace)
    {
        return None;
    }
    Some(unescape_punctuation(&source[start + 1..end]))
}

fn unescape_punctuation(source: &str) -> String {
    let mut text = source.chars().peekable();
    let mut output = String::with_capacity(source.len());
    while let Some(c) = text.next() {
        if c == '\\' && text.peek().is_some_and(char::is_ascii_punctuation) {
            output.push(text.next().unwrap());
        } else {
            output.push(c);
        }
    }
    output
}

fn finish_frame(mut frame: Frame, source: &str) -> Span {
    let node = &mut frame.span.node;
    let entries = frame.parts;
    match node.kind {
        K::BlockCode | K::Html => {
            for entry in entries {
                node.text.push_str(&entry.node.text);
            }
            if node.kind == K::BlockCode && node.string("style") == "indent" {
                node.text.truncate(node.text.trim_end_matches('\n').len());
                let leading = node.text.len() - node.text.trim_start_matches('\n').len();
                node.text.drain(..leading);
                let prefix = source[..frame.span.range.start]
                    .rsplit('\n')
                    .next()
                    .unwrap_or_default();
                let quote_depth = prefix.bytes().filter(|&c| c == b'>').count();
                for line in source[frame.span.range.end..].split_inclusive('\n') {
                    if !quoted_blank(line, quote_depth) {
                        break;
                    }
                    frame.span.range.end += line.len();
                }
            }
        }
        K::List => {
            let tight = !entries.iter().any(|span| {
                span.node
                    .children
                    .iter()
                    .any(|node| node.kind == K::Paragraph)
            });
            node.set("tight", tight);
            node.children = entries
                .into_iter()
                .map(|mut span| {
                    let item = &mut span.node;
                    if item.kind == K::TaskListItem {
                        if item.children.is_empty() {
                            let kind = if tight { K::BlockText } else { K::Paragraph };
                            item.children.push(AstNode::new(kind));
                        }
                        if let Some(first) = item.children.first_mut().filter(|child| {
                            matches!(child.kind, K::Paragraph | K::BlockText)
                                && child.children.is_empty()
                        }) {
                            first.children.push(AstNode::text(K::Text, ""));
                        }
                    }
                    span.node
                })
                .collect();
        }
        K::ListItem | K::TaskListItem | K::BlockQuote => {
            let range = if node.kind == K::BlockQuote {
                frame.span.range.clone()
            } else if let Some(entry) = entries.first() {
                entry.range.start..frame.span.range.end
            } else {
                frame.span.range.clone()
            };
            node.children = block_parts(
                entries,
                source,
                range,
                K::BlockText,
                node.kind == K::BlockQuote,
            );
        }
        K::Emphasis | K::Strong => {
            for entry in entries {
                if matches!(entry.node.kind, K::Emphasis | K::Strong) {
                    let bytes = source.as_bytes();
                    let before = entry.range.start > 0
                        && bytes[entry.range.start - 1] == bytes[entry.range.start];
                    let after = entry.range.end < bytes.len()
                        && bytes[entry.range.end - 1] == bytes[entry.range.end];
                    if !before {
                        node.children.push(AstNode::text(K::Text, ""));
                    }
                    node.children.push(entry.node);
                    if !after {
                        node.children
                            .push(AstNode::text(K::Text, "").text_group(TextGroup::Escape));
                    }
                } else {
                    append(&mut node.children, entry.node);
                }
            }
        }
        _ => {
            for entry in entries {
                append(&mut node.children, entry.node);
            }
            finish_inline(&mut node.children);
        }
    }
    frame.span
}

fn append(parts: &mut Vec<AstNode>, node: AstNode) {
    if node.kind == K::Text && node.text_group == TextGroup::Merge {
        if let Some(previous) = parts.last_mut().filter(|previous| {
            previous.kind == K::Text
                && previous.text_group != TextGroup::Escape
                && !entity_boundary(&previous.text, &node.text)
        }) {
            previous.text.push_str(&node.text);
            return;
        }
    }
    parts.push(node);
}

static ENTITY_TAIL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:#[0-9]{1,7}|#[xX][0-9a-fA-F]+|[^\t\n\f <&#;]{1,32});").unwrap()
});

fn entity_boundary(left: &str, right: &str) -> bool {
    left.ends_with('&') && ENTITY_TAIL.is_match(right)
}

fn finish_inline(children: &mut Vec<AstNode>) {
    let emphasis = children.iter().any(|node| {
        matches!(node.kind, K::Strong | K::Emphasis)
            || (node.kind == K::Text
                && node.text_group != TextGroup::Escape
                && node.text.contains(['*', '_']))
    });
    if !emphasis
        || !children
            .windows(2)
            .any(|pair| pair.iter().all(|node| node.kind == K::Text))
    {
        return;
    }
    let mut merged = Vec::with_capacity(children.len());
    for mut node in std::mem::take(children) {
        if node.kind == K::Text {
            if node.text.is_empty() {
                continue;
            }
            node.text_group = TextGroup::Merge;
        }
        append(&mut merged, node);
    }
    *children = merged;
}

fn quoted_blank(mut line: &str, depth: usize) -> bool {
    for _ in 0..depth {
        let Some(rest) = line.trim_start_matches([' ', '\t']).strip_prefix('>') else {
            return false;
        };
        line = rest;
    }
    line.trim_matches([' ', '\t', '\n']).is_empty()
}

fn blank_gaps(source: &str, range: Range<usize>, check_start: bool) -> usize {
    if range.is_empty() {
        return 0;
    }
    let starts_line = range.start == 0 || source.as_bytes()[range.start - 1] == b'\n';
    let mut lines = source[range].split_inclusive('\n');
    if !starts_line && !check_start {
        lines.next();
    }
    let mut in_blank = false;
    let mut count = 0;
    for line in lines {
        let blank = line.ends_with('\n') && line.trim_matches([' ', '\t', '\n', '>']).is_empty();
        if blank && !in_blank {
            count += 1;
        }
        in_blank = blank;
    }
    count
}

fn inline_block_node(kind: K, mut children: Vec<AstNode>) -> AstNode {
    finish_inline(&mut children);
    AstNode::new(kind).children(children)
}

fn block_parts(
    parts: Vec<Span>,
    source: &str,
    range: Range<usize>,
    inline_block: K,
    trailing_blanks: bool,
) -> Vec<AstNode> {
    let mut nodes = Vec::new();
    let mut cursor = range.start;
    let mut pending = Vec::new();
    for part in parts {
        let blanks = if part.range.start >= cursor {
            blank_gaps(source, cursor..part.range.start, cursor == range.start)
        } else {
            0
        };
        if blanks > 0 {
            if !pending.is_empty() {
                nodes.push(inline_block_node(
                    inline_block,
                    std::mem::take(&mut pending),
                ));
            }
            nodes.extend((0..blanks).map(|_| AstNode::new(K::BlankLine)));
        }
        cursor = cursor.max(part.range.end);
        if part.inline {
            append(&mut pending, part.node);
        } else {
            if !pending.is_empty() {
                nodes.push(inline_block_node(
                    inline_block,
                    std::mem::take(&mut pending),
                ));
            }
            nodes.push(part.node);
        }
    }
    if !pending.is_empty() {
        nodes.push(inline_block_node(inline_block, pending));
    }
    if trailing_blanks && cursor < range.end {
        let blanks = blank_gaps(source, cursor..range.end, cursor == range.start);
        nodes.extend((0..blanks).map(|_| AstNode::new(K::BlankLine)));
    }
    nodes
}
