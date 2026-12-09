use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap},
    ops::Range,
    path::Path,
    rc::Rc,
    sync::LazyLock,
};

use num_rational::Ratio;
use pulldown_cmark::{CodeBlockKind, Event, LinkType, Options, Parser, Tag};
use regex::Regex;
use serde_json::json;

use crate::{
    AstNode, NodeKind, callout_icon, normalized_label, quote_path, starts_ignore_ascii_case,
};

pub(super) const OPTIONS: Options = Options::ENABLE_TASKLISTS;

pub(super) enum Extension {
    Callout(AstNode),
    Embed(AstNode),
    Formatted {
        kind: NodeKind,
        source: String,
    },
    Table(Table),
    Template {
        reference: String,
        inline: bool,
        folded: bool,
    },
    WikiLink {
        target: String,
        label: String,
    },
    WebLink(String),
    FootnoteReference(String),
    UnresolvedFootnote(String),
}

#[derive(Default)]
struct Ranges(Vec<Range<usize>>);

impl Ranges {
    fn normalize(&mut self) {
        self.0.sort_unstable_by_key(|range| range.start);
        let mut result: Vec<Range<usize>> = Vec::with_capacity(self.0.len());
        for range in self.0.drain(..) {
            if let Some(last) = result.last_mut().filter(|last| last.end >= range.start) {
                last.end = last.end.max(range.end);
            } else {
                result.push(range);
            }
        }
        self.0 = result;
    }

    fn contains(&self, position: usize) -> bool {
        self.at(position).is_some()
    }

    fn at(&self, position: usize) -> Option<&Range<usize>> {
        let prior = self.0.partition_point(|range| range.start <= position);
        prior
            .checked_sub(1)
            .map(|index| &self.0[index])
            .filter(|range| range.contains(&position))
    }
}

#[derive(Default)]
struct Scan {
    protected: Ranges,
    reference_definitions: Ranges,
    inline_code_starts: BTreeSet<usize>,
    indented: Ranges,
    links: Ranges,
    containers: Ranges,
}

impl Scan {
    fn new(source: &str) -> Self {
        let mut scan = Self::default();
        let parser = Parser::new_ext(source, OPTIONS);
        for (_, definition) in parser.reference_definitions().iter() {
            scan.reference_definitions.0.push(definition.span.clone());
        }
        for (event, range) in parser.into_offset_iter() {
            match event {
                Event::Start(Tag::CodeBlock(CodeBlockKind::Indented)) => {
                    scan.indented.0.push(range)
                }
                Event::Start(Tag::CodeBlock(_)) | Event::Html(_) | Event::InlineHtml(_) => {
                    scan.protected.0.push(range);
                }
                Event::Code(_) => {
                    scan.inline_code_starts.insert(range.start);
                    scan.protected.0.push(range);
                }
                Event::Start(Tag::Heading { .. }) => {
                    let raw = source[range.clone()].trim_end_matches('\n');
                    if let Some((_, last_line)) = raw.rsplit_once('\n') {
                        let underline = last_line.trim_start_matches([' ', '\t', '>']);
                        if underline.starts_with('=') {
                            scan.protected
                                .0
                                .push(range.start + raw.len() - underline.len()..range.end);
                        }
                    }
                }
                Event::Start(Tag::BlockQuote(_) | Tag::List(_)) => scan.containers.0.push(range),
                Event::Start(Tag::Link { link_type, .. } | Tag::Image { link_type, .. }) => {
                    if matches!(link_type, LinkType::Autolink | LinkType::Email) {
                        scan.protected.0.push(range.clone());
                    } else {
                        let raw = &source[range.clone()];
                        if let Some(start) = raw.rfind("](").or_else(|| raw.rfind("][")) {
                            scan.protected.0.push(range.start + start + 1..range.end);
                        }
                    }
                    scan.links.0.push(range);
                }
                _ => {}
            }
        }
        scan.protected.normalize();
        scan.reference_definitions.normalize();
        scan.indented.normalize();
        scan.links.normalize();
        scan.containers.normalize();
        scan
    }
}

pub(super) struct Replacement {
    pub original: String,
    pub extension: Option<Extension>,
}

pub(super) struct Prepared<'a> {
    pub source: Cow<'a, str>,
    pub block_prefix: String,
    pub inline_prefix: String,
    pub replacements: Vec<Replacement>,
}

impl<'a> Prepared<'a> {
    pub(super) fn new(
        source: &'a str,
        allow_templates: bool,
        inline_only: bool,
        allow_bare_links: bool,
        tag_documents: &dyn Fn(&str) -> Vec<crate::TagDocument>,
        footnotes: &mut HashMap<String, Rc<str>>,
    ) -> Self {
        let nonce = (0..)
            .find(|id| {
                !source.contains(&format!("<!--PersonalWiki:{id}:"))
                    && !source.contains(&format!("\u{e000}{id}:"))
            })
            .unwrap();
        let mut result = Self {
            source: Cow::Borrowed(source),
            block_prefix: format!("<!--PersonalWiki:{nonce}:"),
            inline_prefix: format!("\u{e000}{nonce}:"),
            replacements: Vec::new(),
        };
        let custom_inline = INLINE_START.is_match(source);
        let custom_block = !inline_only && (source.contains('|') || source.contains("!!!"));
        if !custom_inline && !custom_block {
            return result;
        }
        let scan = Scan::new(source);
        let blocked = if inline_only {
            Cow::Borrowed(source)
        } else {
            Cow::Owned(result.block_extensions(
                source,
                &scan,
                allow_templates,
                tag_documents,
                footnotes,
            ))
        };
        let scan = if blocked == source {
            scan
        } else {
            Scan::new(&blocked)
        };
        result.source = result
            .inline_extensions(
                &blocked,
                &scan,
                allow_templates,
                allow_bare_links,
                tag_documents,
                footnotes,
            )
            .map_or(blocked, Cow::Owned);
        result
    }

    fn block_extensions(
        &mut self,
        source: &str,
        scan: &Scan,
        allow_templates: bool,
        tag_documents: &dyn Fn(&str) -> Vec<crate::TagDocument>,
        footnotes: &mut HashMap<String, Rc<str>>,
    ) -> String {
        let mut lines = Vec::new();
        let mut offset = 0;
        for line in source.split_inclusive('\n') {
            lines.push((offset, line));
            offset += line.len();
        }
        let mut prepared = String::with_capacity(source.len());
        let mut row = 0;
        let mut literal_indent_end = 0;
        while let Some(&(offset, line)) = lines.get(row) {
            let raw = line.trim_matches([' ', '\t', '\n']);
            let indentation = line.len() - line.trim_start_matches([' ', '\t']).len();
            if raw.is_empty()
                || scan.containers.contains(offset + indentation)
                || (scan.protected.contains(offset + indentation)
                    && !scan.inline_code_starts.contains(&(offset + indentation)))
                || offset < literal_indent_end
            {
                prepared.push_str(line);
                row += 1;
                continue;
            }
            let start = row;
            if indentation < 4 && !line[..indentation].contains('\t') {
                if let Some((end, key, body)) = footnote_definition(source, offset, indentation) {
                    footnotes.entry(key).or_insert_with(|| Rc::from(body));
                    row = lines.partition_point(|&(offset, _)| offset < end);
                    continue;
                }
            }
            if scan.reference_definitions.contains(offset + indentation) {
                prepared.push_str(line);
                row += 1;
                continue;
            }
            let special =
                if let Some(template) = allow_templates.then(|| template(raw, false)).flatten() {
                    let (length, extension) = template;
                    (length == raw.len()).then_some(extension)
                } else if let Some((len, embed)) = delimited(raw, "![[", "]]", "[]") {
                    if len == raw.len() {
                        let node = embed_node(embed.trim(), tag_documents);
                        (node.kind != NodeKind::Image
                            || node.attrs.contains_key("width")
                            || node.attrs.contains_key("height"))
                        .then_some(Extension::Embed(node))
                    } else {
                        None
                    }
                } else if let Some((level, body)) =
                    callout(line.trim_start_matches([' ', '\t']).trim_end_matches('\n'))
                {
                    let mut bodies = vec![body.trim()];
                    while let Some((_, next)) = lines.get(row + 1) {
                        let Some((next_level, next_body)) =
                            callout(next.trim_start_matches([' ', '\t']).trim_end_matches('\n'))
                        else {
                            break;
                        };
                        if next_level != level {
                            break;
                        }
                        bodies.push(next_body.trim());
                        row += 1;
                    }
                    let (icon, label) = callout_icon(level);
                    Some(Extension::Callout(
                        AstNode::text(NodeKind::Callout, bodies.join("\n")).attrs(
                            json!({"level": level, "lines": bodies, "icon": icon, "label": label}),
                        ),
                    ))
                } else if indentation <= 3 && !line[..indentation].contains('\t') {
                    table_at(&lines, row).and_then(|(last_row, table)| {
                        row = last_row;
                        table.map(Extension::Table)
                    })
                } else {
                    None
                };

            if let Some(special) = special {
                let id = self.replacements.len();
                let end = lines
                    .get(row + 1)
                    .map(|&(offset, _)| offset)
                    .unwrap_or(source.len());
                self.replacements.push(Replacement {
                    original: source[offset..end].to_owned(),
                    extension: Some(special),
                });
                prepared.push_str(&format!("{}{id}-->\n", self.block_prefix));
            } else {
                if let Some(indented) = scan.indented.at(offset + indentation) {
                    literal_indent_end = indented.end;
                }
                for &(_, line) in &lines[start..=row] {
                    prepared.push_str(line);
                }
            }
            row += 1;
        }
        prepared
    }

    fn inline_extensions(
        &mut self,
        source: &str,
        scan: &Scan,
        allow_templates: bool,
        allow_bare_links: bool,
        tag_documents: &dyn Fn(&str) -> Vec<crate::TagDocument>,
        footnotes: &HashMap<String, Rc<str>>,
    ) -> Option<String> {
        let mut result: Option<String> = None;
        let mut copied = 0;
        let mut position = 0;
        let mut no_highlight_end = false;
        let mut no_spoiler_end = false;
        let mut no_strike_end = false;
        while let Some(found) = INLINE_START.find_at(source, position) {
            let start = found.start();
            let tail = &source[start..];
            position = if matches!(found.as_str(), "[[" | "~~") {
                start + 1
            } else {
                found.end()
            };
            if scan.protected.contains(start)
                || scan.reference_definitions.contains(start)
                || scan.indented.contains(start)
                || escaped(source, start)
            {
                continue;
            }
            let matched = match found.as_str() {
                "![[" => delimited(tail, "![[", "]]", "[]").map(|(len, raw)| {
                    (len, Extension::Embed(embed_node(raw.trim(), tag_documents)))
                }),
                "[[" if start == 0 || source.as_bytes()[start - 1] != b'!' => {
                    delimited(tail, "[[", "]]", "[]").map(|(len, raw)| {
                        let raw = raw.trim();
                        let (target, label) = raw.split_once('|').unwrap_or((raw, raw));
                        (
                            len,
                            Extension::WikiLink {
                                target: target.trim().to_owned(),
                                label: label.trim().to_owned(),
                            },
                        )
                    })
                }
                "[^" => FOOTNOTE
                    .find(tail)
                    .filter(|m| !tail[m.end()..].starts_with(':'))
                    .map(|m| {
                        let key = normalized_label(&tail[2..m.end() - 1]);
                        let note = if footnotes.contains_key(&key) {
                            Extension::FootnoteReference(key)
                        } else {
                            Extension::UnresolvedFootnote(m.as_str().to_owned())
                        };
                        (m.end(), note)
                    }),
                "{{" if allow_templates => template(tail, true),
                "||" => match template_marker(tail) {
                    Some((len, reference, true)) if allow_templates && !reference.is_empty() => {
                        Some((
                            len,
                            Extension::Template {
                                reference: reference.to_owned(),
                                inline: true,
                                folded: true,
                            },
                        ))
                    }
                    Some(_) => None,
                    None => format_delimiter(tail, "||", NodeKind::Spoiler, &mut no_spoiler_end),
                },
                "==" => format_delimiter(tail, "==", NodeKind::Highlight, &mut no_highlight_end),
                "~~" => strikethrough(tail, &mut no_strike_end),
                "http://" | "https://" if allow_bare_links && !scan.links.contains(start) => {
                    let matched = BARE_LINK.find(tail);
                    matched.map(|m| (m.end(), Extension::WebLink(m.as_str().to_owned())))
                }
                _ => None,
            };
            if let Some((len, extension)) = matched {
                let id = self.replacements.len();
                self.replacements.push(Replacement {
                    original: source[start..start + len].to_owned(),
                    extension: Some(extension),
                });
                let result = result.get_or_insert_with(|| String::with_capacity(source.len()));
                result.push_str(&source[copied..start]);
                result.push_str(&format!("{}{id}\u{e001}", self.inline_prefix));
                copied = start + len;
                position = copied;
            }
        }
        if let Some(result) = &mut result {
            result.push_str(&source[copied..]);
        }
        result
    }
}

static INLINE_START: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"!\[\[|\[\[|\[\^|\|\||\{\{|==|~~|https?://").unwrap());
static BARE_LINK: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"^https?://[^\s<]+[^<.,:;"')\]\s]"#).unwrap());
static FOOTNOTE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\[\^(?:[^\s\\\[\]]|\\.){1,500}\]").unwrap());

pub(super) fn escaped(source: &str, offset: usize) -> bool {
    source.as_bytes()[..offset]
        .iter()
        .rev()
        .take_while(|&&b| b == b'\\')
        .count()
        % 2
        == 1
}

fn delimited<'a>(
    raw: &'a str,
    opening: &str,
    closing: &str,
    invalid: &str,
) -> Option<(usize, &'a str)> {
    let inner = raw.strip_prefix(opening)?;
    let end = inner.find(|c| c == '\n' || invalid.contains(c))?;
    let body = &inner[..end];
    if body.is_empty() || !inner[end..].starts_with(closing) {
        return None;
    }
    Some((opening.len() + end + closing.len(), body))
}

fn template(raw: &str, inline: bool) -> Option<(usize, Extension)> {
    let (end, reference, folded) = template_marker(raw)?;
    (!reference.is_empty()).then(|| {
        (
            end,
            Extension::Template {
                reference: reference.to_owned(),
                inline,
                folded,
            },
        )
    })
}

fn template_marker(raw: &str) -> Option<(usize, &str, bool)> {
    let (start, folded) = match raw.strip_prefix("||") {
        Some(rest) => (rest.trim_start_matches([' ', '\t']), true),
        None => (raw, false),
    };
    let (length, reference) = delimited(start, "{{", "}}", "{}")?;
    let mut end = raw.len() - start.len() + length;
    if folded {
        let remainder = raw[end..].trim_start_matches([' ', '\t']);
        let bars = if remainder.starts_with("||") {
            2
        } else if remainder.starts_with('|') {
            1
        } else {
            return None;
        };
        end = raw.len() - remainder.len() + bars;
    }
    Some((end, reference.trim(), folded))
}

fn format_delimiter(
    raw: &str,
    marker: &str,
    kind: NodeKind,
    exhausted: &mut bool,
) -> Option<(usize, Extension)> {
    let inner = &raw[marker.len()..];
    if *exhausted || inner.chars().next().is_none_or(char::is_whitespace) {
        return None;
    }
    let Some(boundary) =
        inner
            .as_bytes()
            .windows(marker.len())
            .enumerate()
            .find_map(|(index, bytes)| {
                (bytes == marker.as_bytes()
                    && inner[..index]
                        .chars()
                        .next_back()
                        .is_some_and(|c| !c.is_whitespace()))
                .then_some(index)
            })
    else {
        *exhausted = true;
        return None;
    };
    Some((
        boundary + 2 * marker.len(),
        Extension::Formatted {
            kind,
            source: inner[..boundary].to_owned(),
        },
    ))
}

fn strikethrough(raw: &str, exhausted: &mut bool) -> Option<(usize, Extension)> {
    let inner = &raw[2..];
    if *exhausted
        || inner
            .chars()
            .next()
            .is_none_or(|c| c == '~' || c.is_whitespace())
    {
        return None;
    }
    let mut position = 0;
    while let Some(found) = inner[position..].find("~~") {
        let boundary = position + found;
        let after = &inner[boundary + 2..];
        if !(after.starts_with('~') && !after.starts_with("~~")) {
            let prior = inner[..boundary].chars().next_back();
            let escaped_marker = prior == Some('~')
                && boundary >= 2
                && inner.as_bytes()[boundary - 2] == b'\\'
                && !escaped(inner, boundary - 2);
            if escaped_marker || prior.is_some_and(|c| c != '~' && !c.is_whitespace()) {
                return Some((
                    boundary + 4,
                    Extension::Formatted {
                        kind: NodeKind::Strikethrough,
                        source: inner[..boundary].to_owned(),
                    },
                ));
            }
        }
        position = boundary + 1;
    }
    *exhausted = true;
    None
}

fn callout(line: &str) -> Option<(&str, &str)> {
    let rest = line.strip_prefix("!!!")?.trim_start_matches([' ', '\t']);
    let end = rest.find([' ', '\t'])?;
    let level = &rest[..end];
    matches!(level, "note" | "info" | "warn" | "danger").then_some((level, &rest[end..]))
}

fn footnote_definition(
    source: &str,
    offset: usize,
    header_indent: usize,
) -> Option<(usize, String, &str)> {
    let header = &source[offset + header_indent..];
    if !header.starts_with("[^") {
        return None;
    }
    let label = FOOTNOTE.find(header)?;
    let remainder = header[label.end()..].strip_prefix(':')?;
    if !remainder.starts_with([' ', '\t', '\n']) {
        return None;
    }
    let body_start = offset + header_indent + label.end() + 2;
    let mut end = body_start + line_and_breaks(&source[body_start..]);
    while end < source.len() {
        let remaining = &source[end..];
        let indent = remaining.bytes().take_while(|&b| b == b' ').count();
        if indent <= header_indent || indent > header_indent + 4 {
            break;
        }
        end += line_and_breaks(remaining);
    }
    let key = normalized_label(&header[2..label.end() - 1]);
    Some((end, key, &source[body_start..end]))
}

fn line_and_breaks(source: &str) -> usize {
    let line_end = source.find('\n').unwrap_or(source.len());
    line_end
        + source[line_end..]
            .bytes()
            .take_while(|&b| b == b'\n')
            .count()
}

fn call_arguments<'a>(raw: &'a str, name: &str) -> Option<&'a str> {
    if starts_ignore_ascii_case(raw, name) {
        raw[name.len()..].strip_prefix('(')?.strip_suffix(')')
    } else {
        None
    }
}

fn embed_node(raw: &str, tag_documents: &dyn Fn(&str) -> Vec<crate::TagDocument>) -> AstNode {
    if let Some(tag) = call_arguments(raw, "tag")
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
    {
        let documents: Vec<_> = tag_documents(tag)
            .into_iter()
            .map(|doc| {
                let url = format!("/doc/{}", quote_path(&doc.slug));
                json!({"title": doc.title, "slug": doc.slug, "url": url})
            })
            .collect();
        let links = documents
            .iter()
            .map(|doc| {
                let title = doc["title"].as_str().unwrap_or_default();
                AstNode::text(NodeKind::Link, title)
                    .attrs(json!({"kind": "wiki", "target": title, "url": doc["url"]}))
            })
            .collect();
        return AstNode::new(NodeKind::TagEmbed)
            .attrs(json!({"tag": tag, "documents": documents}))
            .children(links);
    }
    if let Some(args) = call_arguments(raw, "youtube") {
        return youtube_node(args);
    }
    let mut segments = raw.split(',').map(str::trim);
    let main = segments.next().unwrap_or_default();
    let (filename, alt) = main
        .split_once('|')
        .map(|(f, a)| (f.trim(), a.trim()))
        .unwrap_or((main, ""));
    if filename.is_empty() {
        return AstNode::text(NodeKind::Error, "Invalid image embed: missing file name")
            .attrs(json!({"kind": "image_embed"}));
    }
    let filename = filename.replace('\\', "/");
    let alt = if alt.is_empty() {
        Path::new(&filename)
            .file_stem()
            .and_then(|p| p.to_str())
            .unwrap_or("image")
    } else {
        alt
    };
    let url = format!("/img/{}", quote_path(&filename));
    let mut node = AstNode::new(NodeKind::Image)
        .attrs(json!({"url": url, "alt": alt}))
        .children(vec![AstNode::text(NodeKind::Text, alt)]);
    for (key, value) in segments.filter_map(option) {
        if matches!(key.as_str(), "width" | "height") {
            if let Some(value) = dimension(value) {
                node.set(&key, value);
            }
        }
    }
    node
}

fn option(raw: &str) -> Option<(String, &str)> {
    let (key, value) = raw.split_once('=')?;
    Some((key.trim().to_ascii_lowercase(), value.trim()))
}

fn dimension(text: &str) -> Option<u32> {
    let text = text.trim_end_matches(')');
    if text.is_empty() {
        return None;
    }
    let mut value = 0_u32;
    for c in text.chars() {
        value = (value * 10 + decimal(c)?).min(3840);
    }
    Some(value.max(120))
}

fn decimal(character: char) -> Option<u32> {
    static DECIMAL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{Nd}$").unwrap());
    if let Some(digit) = character.to_digit(10) {
        return Some(digit);
    }
    let mut buffer = [0; 4];
    if !DECIMAL.is_match(character.encode_utf8(&mut buffer)) {
        return None;
    }
    let mut start = character as u32;
    while char::from_u32(start - 1)
        .is_some_and(|previous| DECIMAL.is_match(previous.encode_utf8(&mut buffer)))
    {
        start -= 1;
    }
    Some((character as u32 - start) % 10)
}

fn timestamp(text: &str) -> Option<u64> {
    let mut seconds = 0_u64;
    let mut components = 0;
    for part in text.split(':') {
        components += 1;
        if part.is_empty() || components > 3 {
            return None;
        }
        let amount = part.chars().try_fold(0_u64, |number, c| {
            number.checked_mul(10)?.checked_add(decimal(c)? as u64)
        })?;
        seconds = seconds.checked_mul(60)?.checked_add(amount)?;
    }
    Some(seconds)
}

fn youtube_node(args: &str) -> AstNode {
    let mut parts = args.split(',').map(str::trim).filter(|p| !p.is_empty());
    let video = parts.next().unwrap_or_default();
    if !(6..=20).contains(&video.len())
        || !video
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        let text = if video.is_empty() {
            "Invalid youtube embed: missing video id".to_owned()
        } else {
            format!("Invalid youtube video id: {video}")
        };
        return AstNode::text(NodeKind::Error, text).attrs(json!({"kind": "youtube_embed"}));
    }
    let (mut width, mut height, mut start) = (None, None, None);
    for (key, value) in parts.filter_map(option) {
        match key.as_str() {
            "width" => width = dimension(value).or(width),
            "height" => height = dimension(value).or(height),
            "start" => start = timestamp(value).or(start),
            _ => {}
        }
    }
    let (width, height) = match (width, height) {
        (Some(w), Some(h)) => (w, h),
        (Some(w), None) => (w, (f64::from(w) * (9.0 / 16.0)).round_ties_even() as u32),
        (None, Some(h)) => ((f64::from(h) * 16.0 / 9.0).round_ties_even() as u32, h),
        (None, None) => (560, 315),
    };
    let mut url = format!("https://www.youtube.com/embed/{video}");
    if let Some(seconds) = start {
        url.push_str(&format!("?start={seconds}"));
    }
    AstNode::new(NodeKind::Youtube).attrs(
        json!({"video_id": video, "url": url, "width": width, "height": height, "start": start}),
    )
}

pub(super) struct Cell {
    pub text: String,
    pub alignment: Option<&'static str>,
    pub colspan: usize,
    pub rowspan: usize,
}

pub(super) struct Table {
    pub column_widths: Option<Vec<f64>>,
    pub header: Vec<Cell>,
    pub rows: Vec<Vec<Cell>>,
}

type Layout = Vec<(i64, Option<&'static str>)>;

fn table_content(line: &str, pipes: bool) -> Option<&str> {
    let line = line.trim_end_matches(['\n', ' ', '\t']);
    if pipes {
        line.trim_start_matches(' ')
            .strip_prefix('|')?
            .strip_suffix('|')
    } else {
        line.contains('|').then_some(line)
    }
}

fn table_cells(line: &str) -> Vec<&str> {
    let mut columns = Vec::new();
    let mut start = 0;
    for (index, _) in line.match_indices('|') {
        if !escaped(line, index) {
            columns.push(line[start..index].trim());
            start = index + 1;
        }
    }
    columns.push(line[start..].trim());
    columns
}

fn table_layout(columns: &[&str]) -> Option<Layout> {
    columns
        .iter()
        .map(|column| {
            let dashes = column.trim_start_matches(':').trim_end_matches(':');
            if dashes.len() < 3
                || column.len() - dashes.len() > 2
                || !dashes.bytes().all(|b| b == b'-')
            {
                return None;
            }
            let alignment = match (column.starts_with(':'), column.ends_with(':')) {
                (true, true) => Some("center"),
                (true, false) => Some("left"),
                (false, true) => Some("right"),
                (false, false) => None,
            };
            if column.len() - dashes.len()
                != usize::from(column.starts_with(':')) + usize::from(column.ends_with(':'))
            {
                return None;
            }
            Some((dashes.len() as i64, alignment))
        })
        .collect()
}

fn boundaries(layout: &Layout) -> Vec<Ratio<i64>> {
    let total: i64 = layout.iter().map(|(width, _)| *width).sum();
    let mut cursor = 0;
    let mut result = vec![Ratio::from_integer(cursor)];
    for &(width, _) in layout {
        cursor += width;
        result.push(Ratio::new(cursor, total));
    }
    result
}

fn table_at(lines: &[(usize, &str)], first: usize) -> Option<(usize, Option<Table>)> {
    let header_line = lines[first].1;
    let pipes = table_content(header_line, true).is_some();
    let header = table_cells(table_content(header_line, pipes)?);
    let separator = table_content(lines.get(first + 1)?.1, pipes)?;
    let invalid = || {
        pipes.then(|| {
            let end = lines[first + 1..]
                .iter()
                .take_while(|line| table_content(line.1, true).is_some())
                .count();
            (first + end, None)
        })
    };
    let Some(layout) = table_layout(&table_cells(separator)) else {
        return invalid();
    };
    if header.len() != layout.len() {
        return invalid();
    }
    let mut layouts = vec![layout];
    let mut body = Vec::new();
    let mut current = first + 2;
    while let Some(line) = lines
        .get(current)
        .and_then(|line| table_content(line.1, pipes))
    {
        let columns = table_cells(line);
        if let Some(layout) = table_layout(&columns) {
            layouts.push(layout);
        } else if columns.len() == layouts.last()?.len() {
            body.push((columns, layouts.len() - 1));
        } else {
            return invalid();
        }
        current += 1;
    }

    let base = layouts[0]
        .iter()
        .map(|(width, _)| *width)
        .collect::<Vec<_>>();
    let same_widths = layouts.iter().all(|layout| {
        layout
            .iter()
            .map(|(width, _)| *width)
            .eq(base.iter().copied())
    });
    let (widths, spans) = if same_widths {
        let widths = (!base.iter().all(|&width| width == 3))
            .then(|| base.into_iter().map(|width| width as f64).collect());
        (
            widths,
            layouts
                .iter()
                .map(|layout| vec![1; layout.len()])
                .collect::<Vec<_>>(),
        )
    } else {
        let layout_boundaries: Vec<_> = layouts.iter().map(boundaries).collect();
        let grid: Vec<_> = layout_boundaries
            .iter()
            .flatten()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let widths = grid
            .windows(2)
            .map(|pair| {
                let width = pair[1] - pair[0];
                *width.numer() as f64 / *width.denom() as f64
            })
            .collect();
        let spans = layout_boundaries
            .iter()
            .map(|bounds| {
                bounds
                    .windows(2)
                    .map(|pair| {
                        grid.binary_search(&pair[1]).unwrap()
                            - grid.binary_search(&pair[0]).unwrap()
                    })
                    .collect()
            })
            .collect();
        (Some(widths), spans)
    };
    let mut rows = Vec::<Vec<Cell>>::with_capacity(body.len() + 1);
    let mut above: Vec<Option<(usize, usize)>> = vec![None; layouts[0].len()];
    let mut active_layout = 0;
    for (columns, id) in std::iter::once((header, 0)).chain(body) {
        if id != active_layout {
            above.clear();
            above.resize(layouts[id].len(), None);
            active_layout = id;
        }
        let mut row = Vec::with_capacity(columns.len());
        for (index, (text, origin)) in columns.into_iter().zip(&mut above).enumerate() {
            if text == "="
                && let Some((row_index, cell_index)) = *origin
            {
                rows[row_index][cell_index].rowspan += 1;
                continue;
            }
            *origin = Some((rows.len(), row.len()));
            row.push(Cell {
                text: text.to_owned(),
                alignment: layouts[id][index].1,
                colspan: spans[id][index],
                rowspan: 1,
            });
        }
        rows.push(row);
    }
    let mut rows = rows.into_iter();
    Some((
        current - 1,
        Some(Table {
            column_widths: widths,
            header: rows.next()?,
            rows: rows.collect(),
        }),
    ))
}
