use std::{collections::HashMap, sync::LazyLock};

use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Value, json};

pub mod chart;
mod html;
mod parser;
mod syntax;

pub const AST_VERSION: u8 = 1;
pub const TOC_RESERVED_TITLES: [&str; 7] = ["TOC", "TOC1", "TOC2", "TOC3", "TOC4", "TOC5", "TOC6"];

pub struct TagDocument {
    pub title: String,
    pub slug: String,
}

pub struct RenderContext<'a> {
    pub resolve_doc_reference: &'a dyn Fn(&str) -> Option<String>,
    pub read_document: &'a dyn Fn(&str) -> Option<String>,
    pub list_tag_documents: &'a dyn Fn(&str) -> Vec<TagDocument>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    BlankLine,
    BlockCode,
    BlockQuote,
    BlockText,
    Callout,
    Codespan,
    Emphasis,
    Error,
    FootnoteItem,
    FootnoteRef,
    Footnotes,
    Heading,
    Highlight,
    Html,
    Image,
    Kbd,
    Linebreak,
    Link,
    List,
    ListItem,
    Paragraph,
    Softbreak,
    Spoiler,
    Strikethrough,
    Strong,
    Table,
    TableBody,
    TableCell,
    TableHead,
    TableRow,
    TagEmbed,
    TaskListItem,
    Template,
    Text,
    ThematicBreak,
    Toc,
    Youtube,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct AstNode {
    #[serde(rename = "type")]
    pub kind: NodeKind,
    pub text: String,
    pub children: Vec<AstNode>,
    pub attrs: Map<String, Value>,
    #[serde(skip)]
    text_group: TextGroup,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum TextGroup {
    #[default]
    Merge,
    Start,
    Escape,
}

impl AstNode {
    fn new(kind: NodeKind) -> Self {
        Self {
            kind,
            text: String::new(),
            children: Vec::new(),
            attrs: Map::new(),
            text_group: TextGroup::Merge,
        }
    }

    fn text(kind: NodeKind, text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            ..Self::new(kind)
        }
    }

    fn text_group(mut self, group: TextGroup) -> Self {
        self.text_group = group;
        self
    }

    fn attrs(mut self, attrs: Value) -> Self {
        if let Value::Object(attrs) = attrs {
            self.attrs = attrs;
        }
        self
    }

    fn children(mut self, children: Vec<Self>) -> Self {
        self.children = children;
        self
    }

    fn string(&self, key: &str) -> &str {
        self.attrs
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    fn boolean(&self, key: &str) -> bool {
        self.attrs
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    fn usize(&self, key: &str) -> usize {
        self.attrs
            .get(key)
            .and_then(Value::as_u64)
            .unwrap_or_default() as usize
    }

    fn set(&mut self, key: &str, value: impl Into<Value>) {
        self.attrs.insert(key.to_owned(), value.into());
    }
}

pub fn render_html(text: &str, context: &RenderContext<'_>) -> String {
    let nodes = parser::DocumentParser::new(context).parse(text);
    html::render(&nodes)
}

pub fn render_ast(text: &str, context: &RenderContext<'_>) -> Vec<AstNode> {
    let mut nodes = parser::DocumentParser::new(context).parse(text);
    let mut headings = Headings::default();
    native_nodes(&mut nodes, &mut headings);
    populate_toc(&mut nodes, &headings);
    nodes
}

static WIKI_REFERENCES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[\[([^\[\]]+)\]\]").unwrap());
static TEMPLATE_REFERENCES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{\{([^{}]+)\}\}").unwrap());

/// Extracts direct references from source, including references in code and escaped
/// source as the original sidecar format does. Template bodies are never expanded.
pub fn extract_references(text: &str) -> (Vec<String>, Vec<String>) {
    let wiki = WIKI_REFERENCES
        .captures_iter(text)
        .filter_map(|captures| {
            let found = captures.get(0)?;
            if found.start() > 0 && text.as_bytes()[found.start() - 1] == b'!' {
                return None;
            }
            let raw = captures.get(1)?.as_str();
            let target = raw.split('|').next()?.trim();
            (!target.is_empty() && !external_wiki_target(target) && !file_wiki_target(target))
                .then(|| target.to_owned())
        })
        .collect();
    let templates = TEMPLATE_REFERENCES
        .captures_iter(text)
        .filter_map(|captures| {
            let target = captures.get(1)?.as_str().trim();
            (!target.is_empty() && toc_level(target).is_none()).then(|| target.to_owned())
        })
        .collect();
    (wiki, templates)
}

fn toc_level(reference: &str) -> Option<u8> {
    TOC_RESERVED_TITLES
        .iter()
        .position(|title| reference.eq_ignore_ascii_case(title))
        .map(|position| if position == 0 { 2 } else { position as u8 })
}

fn normalized_label(label: &str) -> String {
    label
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
        .to_uppercase()
}

fn callout_icon(level: &str) -> (&str, &str) {
    match level {
        "info" => ("i", "정보"),
        "note" => ("💡", "노트"),
        "warn" => ("!", "경고"),
        "danger" => ("!", "위험"),
        _ => ("i", level),
    }
}

fn starts_ignore_ascii_case(text: &str, prefix: &str) -> bool {
    text.get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
}

fn external_wiki_target(target: &str) -> bool {
    ["http://", "https://", "file://"]
        .iter()
        .any(|prefix| starts_ignore_ascii_case(target, prefix))
}

fn file_wiki_target(target: &str) -> bool {
    starts_ignore_ascii_case(target, "file/")
}

const URL_ENCODE_BASE: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'<')
    .add(b'>')
    .add(b'[')
    .add(b']')
    .add(b'\\')
    .add(b'^')
    .add(b'\x60')
    .add(b'{')
    .add(b'|')
    .add(b'}')
    .add(b'\'');
const PATH_ENCODE: &AsciiSet = &URL_ENCODE_BASE
    .add(b':')
    .add(b'?')
    .add(b'#')
    .add(b'@')
    .add(b'!')
    .add(b'$')
    .add(b'&')
    .add(b'(')
    .add(b')')
    .add(b'*')
    .add(b'+')
    .add(b',')
    .add(b';')
    .add(b'=')
    .add(b'%');

fn quote_path(text: &str) -> String {
    utf8_percent_encode(text, PATH_ENCODE).to_string()
}

fn escape_url(text: &str) -> String {
    encode_url(&html_escape::decode_html_entities(text))
}

fn encode_url(text: &str) -> String {
    utf8_percent_encode(text, URL_ENCODE_BASE).to_string()
}

fn decoded_url(text: &str) -> String {
    let mut decoded = text.to_owned();
    for _ in 0..3 {
        let next = percent_decode_str(&decoded).decode_utf8_lossy();
        if next == decoded {
            break;
        }
        decoded = next.into_owned();
    }
    decoded
}

fn safe_native_url(text: &str) -> &str {
    let decoded = decoded_url(text);
    let normalized = decoded.trim();
    if normalized.is_empty()
        || normalized.chars().any(|c| c <= '\x1f' || c == '\x7f')
        || normalized.starts_with("//")
        || normalized.starts_with("\\\\")
    {
        return "#harmful-link";
    }
    if let Some((scheme, rest)) = normalized.split_once(':') {
        let valid_scheme = scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
        if valid_scheme {
            let web = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
            let host = rest
                .strip_prefix("//")
                .and_then(|s| s.split(['/', '?', '#']).next());
            if !web || host.is_none_or(str::is_empty) {
                return "#harmful-link";
            }
        }
    }
    text
}

fn plain_text(nodes: &[AstNode], text: &mut String) {
    for node in nodes {
        if node.kind == NodeKind::Image {
            text.push_str(node.string("alt"));
        }
        text.push_str(&node.text);
        plain_text(&node.children, text);
    }
}

#[derive(Clone, Serialize)]
struct Heading {
    level: usize,
    title: String,
    anchor: String,
}

#[derive(Default)]
struct Headings {
    counts: HashMap<String, usize>,
    headings: Vec<Heading>,
}

impl Headings {
    fn add(&mut self, level: usize, title: String) -> String {
        let folded = caseless::default_case_fold_str(title.trim());
        let mut anchor = String::new();
        let mut dash = false;
        for c in folded.chars() {
            if c.is_whitespace() || c == '_' {
                dash = !anchor.is_empty();
            } else if c.is_alphanumeric() || c == '-' {
                if dash {
                    anchor.push('-');
                    dash = false;
                }
                anchor.push(c);
            }
        }
        let mut anchor = anchor.trim_matches('-').to_owned();
        if anchor.is_empty() {
            anchor.push_str("section");
        }
        let count = self.counts.entry(anchor.clone()).or_default();
        *count += 1;
        if *count > 1 {
            anchor.push_str(&format!("-{count}"));
        }
        if !title.is_empty() {
            self.headings.push(Heading {
                level,
                title,
                anchor: anchor.clone(),
            });
        }
        anchor
    }

    fn at_level(&self, max_level: usize) -> impl Iterator<Item = &Heading> {
        self.headings
            .iter()
            .filter(move |heading| heading.level <= max_level)
    }
}

fn tidy_heading(title: &str) -> String {
    html_escape::decode_html_entities(title)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

static BR_HTML: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^<br\s*/?\s*>$").unwrap());
static KBD_OPEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^<kbd\s*>$").unwrap());
static KBD_CLOSE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^</kbd\s*>$").unwrap());

fn native_html(nodes: &mut Vec<AstNode>) {
    let mut output = Vec::with_capacity(nodes.len());
    let mut pending: Vec<Vec<AstNode>> = Vec::new();
    for node in std::mem::take(nodes) {
        let inline = node.kind == NodeKind::Html && node.boolean("inline");
        let finished = if inline && BR_HTML.is_match(&node.text) {
            AstNode::new(NodeKind::Linebreak).attrs(json!({"source": "html_br"}))
        } else if inline && KBD_OPEN.is_match(&node.text) {
            pending.push(vec![node]);
            continue;
        } else if inline && KBD_CLOSE.is_match(&node.text) && !pending.is_empty() {
            let mut children = pending.pop().unwrap();
            children.remove(0);
            AstNode::new(NodeKind::Kbd)
                .attrs(json!({"source": "html_kbd"}))
                .children(children)
        } else {
            node
        };
        pending.last_mut().unwrap_or(&mut output).push(finished);
    }
    for unmatched in pending {
        output.extend(unmatched);
    }
    *nodes = output;
}

fn native_nodes(nodes: &mut [AstNode], headings: &mut Headings) {
    for node in nodes {
        if matches!(
            node.kind,
            NodeKind::Link | NodeKind::Image | NodeKind::Youtube
        ) {
            let url = safe_native_url(node.string("url")).to_owned();
            node.set("url", url);
        }
        native_nodes(&mut node.children, headings);
        native_html(&mut node.children);
        if node.kind == NodeKind::Image && !node.attrs.contains_key("alt") {
            let mut alt = String::new();
            plain_text(&node.children, &mut alt);
            node.set("alt", alt);
        }
        if node.kind == NodeKind::Heading {
            let mut title = String::new();
            plain_text(&node.children, &mut title);
            let anchor = headings.add(node.usize("level"), tidy_heading(&title));
            node.set("anchor", anchor);
        }
    }
}

fn populate_toc(nodes: &mut [AstNode], headings: &Headings) {
    for node in nodes {
        if node.kind == NodeKind::Toc {
            node.set(
                "headings",
                json!(
                    headings
                        .at_level(node.usize("max_level"))
                        .collect::<Vec<_>>()
                ),
            );
        }
        populate_toc(&mut node.children, headings);
    }
}
