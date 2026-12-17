use std::{collections::HashMap, fmt::Write, sync::LazyLock};

use regex::Regex;

use crate::{AstNode, Headings, NodeKind as K, decoded_url, tidy_heading};

pub(super) fn render(nodes: &[AstNode]) -> String {
    let mut renderer = Renderer::default();
    renderer.assign_block_templates(nodes);
    renderer.assign_headings(nodes, false);
    renderer.include_toc = true;
    let mut html = String::new();
    renderer.nodes(nodes, &mut html);
    html
}

#[derive(Default)]
struct Renderer {
    headings: Headings,
    anchors: HashMap<*const AstNode, String>,
    include_toc: bool,
}

impl Renderer {
    fn assign_block_templates(&mut self, nodes: &[AstNode]) {
        for node in nodes {
            if node.kind == K::Template && !node.boolean("inline") {
                self.assign_headings(&node.children, true);
            } else {
                self.assign_block_templates(&node.children);
            }
        }
    }

    fn assign_headings(&mut self, nodes: &[AstNode], is_template: bool) {
        for node in nodes {
            if node.kind == K::Template && !node.boolean("inline") && !is_template {
                continue;
            }
            self.assign_headings(&node.children, is_template);
            if node.kind == K::Heading {
                let mut rendered = String::new();
                self.nodes(&node.children, &mut rendered);
                let title = tidy_heading(&HTML_TAGS.replace_all(&rendered, ""));
                let anchor = self.headings.add(node.usize("level"), title);
                self.anchors.insert(node, anchor);
            }
        }
    }

    fn nodes(&self, nodes: &[AstNode], html: &mut String) {
        for node in nodes {
            self.node(node, html);
        }
    }

    fn wrapped(&self, opening: &str, node: &AstNode, closing: &str, html: &mut String) {
        html.push_str(opening);
        self.nodes(&node.children, html);
        html.push_str(closing);
    }

    fn node(&self, node: &AstNode, html: &mut String) {
        match node.kind {
            K::Text => entity_text(html, &node.text),
            K::BlankLine => {}
            K::Paragraph => self.wrapped("<p>", node, "</p>\n", html),
            K::BlockText => self.nodes(&node.children, html),
            K::ThematicBreak => html.push_str("<hr />\n"),
            K::Linebreak => html.push_str("<br />\n"),
            K::Softbreak => html.push('\n'),
            K::BlockQuote => self.wrapped("<blockquote>\n", node, "</blockquote>\n", html),
            K::Emphasis => self.wrapped("<em>", node, "</em>", html),
            K::Strong => self.wrapped("<strong>", node, "</strong>", html),
            K::Strikethrough => self.wrapped("<del>", node, "</del>", html),
            K::Highlight => self.wrapped("<mark>", node, "</mark>", html),
            K::Kbd => self.wrapped("<kbd>", node, "</kbd>", html),
            K::Spoiler => self.wrapped(
                "<span class=\"spoiler\" role=\"button\" tabindex=\"0\" aria-pressed=\"false\">",
                node,
                "</span>",
                html,
            ),
            K::Codespan => {
                html.push_str("<code>");
                escaped(html, &node.text, false);
                html.push_str("</code>");
            }
            K::BlockCode => {
                if let Some(result) =
                    crate::chart::parse_fence(node.string("style"), node.string("info"), &node.text)
                {
                    match result {
                        Ok(chart) => render_chart_svg(&chart, html),
                        Err(error) => {
                            html.push_str("<div class=\"wiki-chart-error\" role=\"note\">");
                            escaped(html, "차트를 표시할 수 없습니다. ", false);
                            escaped(html, &error.to_string(), false);
                            html.push_str("</div>\n");
                            code_block(node, html);
                        }
                    }
                } else {
                    code_block(node, html);
                }
            }
            K::Heading => {
                let level = node.usize("level");
                let anchor = self
                    .anchors
                    .get(&(node as *const AstNode))
                    .map(String::as_str)
                    .unwrap_or("section");
                write!(html, "<h{level} id=\"").unwrap();
                escaped(html, anchor, true);
                html.push_str("\">");
                self.nodes(&node.children, html);
                writeln!(html, "</h{level}>").unwrap();
            }
            K::Link => {
                html.push_str("<a href=\"");
                escaped(html, safe_browser_url(node.string("url")), false);
                html.push('"');
                title_attr(html, node.string("title"));
                html.push('>');
                if !node.text.is_empty() {
                    escaped(html, &node.text, true);
                }
                self.nodes(&node.children, html);
                html.push_str("</a>");
            }
            K::Image => {
                let width = node.usize("width");
                let height = node.usize("height");
                html.push_str("<img src=\"");
                escaped(html, safe_browser_url(node.string("url")), false);
                html.push_str("\" alt=\"");
                if width > 0 || height > 0 {
                    escaped(html, node.string("alt"), true);
                    html.push_str("\" loading=\"lazy\"");
                    if width > 0 {
                        write!(html, " width=\"{width}\"").unwrap();
                    }
                    if height > 0 {
                        write!(html, " height=\"{height}\"").unwrap();
                    }
                    html.push('>');
                } else {
                    let mut alt = String::new();
                    self.nodes(&node.children, &mut alt);
                    html.push_str(&HTML_TAGS.replace_all(&alt, ""));
                    html.push('"');
                    title_attr(html, node.string("title"));
                    html.push_str(" />");
                }
            }
            K::Youtube => {
                let width = node.usize("width");
                let height = node.usize("height");
                let src = node.string("url");
                write!(html, "<div class=\"youtube-embed\"><iframe width=\"{width}\" height=\"{height}\" src=\"{src}\" ").unwrap();
                html.push_str(concat!(
                    "title=\"YouTube video player\" loading=\"lazy\" ",
                    "referrerpolicy=\"strict-origin-when-cross-origin\" ",
                    "allow=\"accelerometer; autoplay; clipboard-write; encrypted-media; gyroscope; picture-in-picture; web-share\" ",
                    "allowfullscreen></iframe></div>"
                ));
            }
            K::TagEmbed => {
                html.push_str("<span class=\"tag-document-list\">");
                for (index, link) in node.children.iter().enumerate() {
                    if index > 0 {
                        html.push_str(" ・ ");
                    }
                    self.node(link, html);
                }
                html.push_str("</span>");
            }
            K::Error => {
                html.push_str("<blockquote>\n<p>[");
                escaped(html, &node.text, true);
                html.push_str("]</p>\n</blockquote>\n");
            }
            K::Callout => {
                let level = node.string("level");
                let icon = node.string("icon");
                let label = node.string("label");
                write!(html, "<div class=\"callout callout-{level}\"><span class=\"callout-icon\" aria-label=\"{label}\" title=\"{label}\">{icon}</span>").unwrap();
                self.wrapped(
                    "<div class=\"callout-content\">",
                    node,
                    "</div></div>\n",
                    html,
                );
            }
            K::Template => {
                if node.boolean("folded") {
                    html.push_str("<details class=\"template-fold\"><summary>Template: ");
                    escaped(html, node.string("ref"), true);
                    html.push_str("</summary>\n\n");
                    self.nodes(&node.children, html);
                    html.push_str("</details>\n");
                } else {
                    self.nodes(&node.children, html);
                }
            }
            K::Toc => {
                if self.include_toc {
                    self.toc(node.usize("max_level"), html);
                }
            }
            K::Html => {
                raw_html(html, &node.text);
                if !node.boolean("inline") {
                    html.push('\n');
                }
            }
            K::List => {
                if node.boolean("ordered") {
                    html.push_str("<ol");
                    if node.attrs.contains_key("start") {
                        write!(html, " start=\"{}\"", node.usize("start")).unwrap();
                    }
                    self.wrapped(">\n", node, "</ol>\n", html);
                } else {
                    self.wrapped("<ul>\n", node, "</ul>\n", html);
                }
            }
            K::ListItem => self.wrapped("<li>", node, "</li>\n", html),
            K::TaskListItem => {
                html.push_str("<li class=\"task-list-item\">");
                let paragraph = node
                    .children
                    .first()
                    .filter(|node| node.kind == K::Paragraph);
                if paragraph.is_some() {
                    html.push_str("<p>");
                }
                html.push_str(
                    "<input class=\"task-list-item-checkbox\" type=\"checkbox\" disabled",
                );
                if node.boolean("checked") {
                    html.push_str(" checked");
                }
                html.push_str("/>");
                if let Some(paragraph) = paragraph {
                    self.nodes(&paragraph.children, html);
                    html.push_str("</p>\n");
                    self.nodes(&node.children[1..], html);
                } else {
                    self.nodes(&node.children, html);
                }
                html.push_str("</li>\n");
            }
            K::Table => {
                html.push_str("<table>\n");
                if let Some(widths) = node
                    .attrs
                    .get("column_widths")
                    .and_then(serde_json::Value::as_array)
                {
                    let widths: Vec<_> = widths
                        .iter()
                        .filter_map(serde_json::Value::as_f64)
                        .collect();
                    let total: f64 = widths.iter().sum();
                    if total > 0.0 {
                        html.push_str("<colgroup>\n");
                        for width in widths {
                            writeln!(
                                html,
                                "  <col style=\"width: {}%\">",
                                significant(width / total * 100.0)
                            )
                            .unwrap();
                        }
                        html.push_str("</colgroup>\n");
                    }
                }
                if let [head, body] = node.children.as_slice()
                    && head.kind == K::TableHead
                    && body.kind == K::TableBody
                    && head.children.iter().any(|cell| cell.usize("rowspan") > 1)
                {
                    // A spanning header and its body rows must share an HTML row group.
                    self.wrapped("<tbody>\n<tr>\n", head, "</tr>\n", html);
                    self.wrapped("", body, "</tbody>\n", html);
                    html.push_str("</table>\n");
                } else {
                    self.wrapped("", node, "</table>\n", html);
                }
            }
            K::TableHead => self.wrapped("<thead>\n<tr>\n", node, "</tr>\n</thead>\n", html),
            K::TableBody => self.wrapped("<tbody>\n", node, "</tbody>\n", html),
            K::TableRow => self.wrapped("<tr>\n", node, "</tr>\n", html),
            K::TableCell => {
                let tag = if node.boolean("head") { "th" } else { "td" };
                let align = node.string("align");
                let colspan = node.usize("colspan");
                let rowspan = node.usize("rowspan");
                write!(html, "  <{tag}").unwrap();
                if !align.is_empty() {
                    write!(html, " style=\"text-align:{align}\"").unwrap();
                }
                if colspan > 1 {
                    write!(html, " colspan=\"{colspan}\"").unwrap();
                }
                if rowspan > 1 {
                    write!(html, " rowspan=\"{rowspan}\"").unwrap();
                }
                html.push('>');
                self.nodes(&node.children, html);
                writeln!(html, "</{tag}>").unwrap();
            }
            K::FootnoteRef => {
                let index = node.usize("index");
                write!(html, "<sup class=\"footnote-ref\" id=\"fnref-{index}\"><a href=\"#fn-{index}\">{index}</a></sup>").unwrap();
            }
            K::Footnotes => self.wrapped(
                "<section class=\"footnotes\">\n<ol>\n",
                node,
                "</ol>\n</section>\n",
                html,
            ),
            K::FootnoteItem => {
                let mut inner = String::new();
                self.nodes(&node.children, &mut inner);
                let inner = inner.trim_end();
                let index = node.usize("index");
                let (content, closing) = inner
                    .strip_suffix("</p>")
                    .map(|text| (text, "</p>"))
                    .unwrap_or((inner, ""));
                write!(html, "<li id=\"fn-{index}\">{content}").unwrap();
                if closing.is_empty() {
                    html.push('\n');
                }
                writeln!(
                    html,
                    "<a href=\"#fnref-{index}\" class=\"footnote\">&#8617;</a>{closing}</li>"
                )
                .unwrap();
            }
        }
    }

    fn toc(&self, max_level: usize, html: &mut String) {
        let mut headings = self.headings.at_level(max_level).peekable();
        if headings.peek().is_none() {
            html.push_str(concat!(
                "<nav class=\"wiki-toc wiki-toc-empty\" aria-label=\"Table of contents\">",
                "<strong class=\"wiki-toc-title\">Table of Contents</strong><p>표시할 heading이 없습니다.</p></nav>"
            ));
            return;
        }
        html.push_str(concat!(
            "<nav class=\"wiki-toc\" aria-label=\"Table of contents\">",
            "<strong class=\"wiki-toc-title\">Table of Contents</strong><ol>"
        ));
        for heading in headings {
            write!(
                html,
                "<li class=\"wiki-toc-level-{}\"><a href=\"#",
                heading.level
            )
            .unwrap();
            escaped(html, &heading.anchor, true);
            html.push_str("\">");
            escaped(html, &heading.title, true);
            html.push_str("</a></li>");
        }
        html.push_str("</ol></nav>");
    }
}

fn code_block(node: &AstNode, html: &mut String) {
    html.push_str("<pre><code");
    if let Some(language) = node.string("info").split_whitespace().next() {
        html.push_str(" class=\"language-");
        entity_text(html, language);
        html.push('"');
    }
    html.push('>');
    escaped(html, &node.text, false);
    html.push_str("</code></pre>\n");
}

/// Estimate text width for SVG layout without a browser measurement engine.
/// `chart::MEASURE_EM` is the font size for which this width is reported.
fn chart_text_width(text: &str) -> f32 {
    let width: f32 = text
        .chars()
        .map(|c| match c {
            ' ' => 0.5,
            '\t' => 2.0,
            '\x00'..='\x7f' => 1.0,
            _ => 1.2,
        })
        .sum();
    width * crate::chart::MEASURE_EM
}

fn svg_number(value: f32) -> String {
    let rounded = (value * 100.0).round() / 100.0;
    let mut text = format!("{rounded:.2}");
    if text.contains('.') {
        while text.ends_with('0') {
            text.pop();
        }
        if text.ends_with('.') {
            text.pop();
        }
    }
    if text == "-0" { "0".to_owned() } else { text }
}

fn render_chart_svg(chart: &crate::chart::Chart, html: &mut String) {
    use crate::chart::{Primitive, TextAlign};
    let layout = crate::chart::layout_chart(chart, chart_text_width);
    let style = chart.style();
    write!(html, "<figure class=\"wiki-chart wiki-chart--{style}\">").unwrap();
    write!(
        html,
        "<svg viewBox=\"0 0 {} {}\" width=\"{}\" height=\"{}\" role=\"img\" xmlns=\"http://www.w3.org/2000/svg\">",
        svg_number(layout.width),
        svg_number(layout.height),
        svg_number(layout.width),
        svg_number(layout.height),
    )
    .unwrap();
    html.push_str("<title>");
    escaped(html, chart.title(), false);
    html.push_str("</title>");
    for primitive in &layout.primitives {
        match primitive {
            Primitive::Rect {
                x,
                y,
                width,
                height,
                radius,
                fill,
                stroke,
            } => {
                write!(
                    html,
                    "<rect x=\"{}\" y=\"{}\" width=\"{}\" height=\"{}\"",
                    svg_number(*x),
                    svg_number(*y),
                    svg_number(*width),
                    svg_number(*height)
                )
                .unwrap();
                if *radius > 0.0 {
                    write!(html, " rx=\"{}\"", svg_number(*radius)).unwrap();
                }
                if let Some(fill) = fill {
                    write!(html, " fill=\"{}\"", fill.hex()).unwrap();
                } else {
                    html.push_str(" fill=\"none\"");
                }
                if let Some(stroke) = stroke {
                    write!(
                        html,
                        " stroke=\"{}\" stroke-width=\"{}\"",
                        stroke.color.hex(),
                        svg_number(stroke.width)
                    )
                    .unwrap();
                }
                html.push_str("/>");
            }
            Primitive::Circle {
                center,
                radius,
                fill,
                stroke,
            } => {
                write!(
                    html,
                    "<circle cx=\"{}\" cy=\"{}\" r=\"{}\"",
                    svg_number(center.x),
                    svg_number(center.y),
                    svg_number(*radius)
                )
                .unwrap();
                if let Some(fill) = fill {
                    write!(html, " fill=\"{}\"", fill.hex()).unwrap();
                } else {
                    html.push_str(" fill=\"none\"");
                }
                if let Some(stroke) = stroke {
                    write!(
                        html,
                        " stroke=\"{}\" stroke-width=\"{}\"",
                        stroke.color.hex(),
                        svg_number(stroke.width)
                    )
                    .unwrap();
                }
                html.push_str("/>");
            }
            Primitive::Polyline { points, stroke } => {
                write!(
                    html,
                    "<polyline fill=\"none\" stroke=\"{}\" stroke-width=\"{}\" stroke-linejoin=\"round\" points=\"",
                    stroke.color.hex(),
                    svg_number(stroke.width)
                )
                .unwrap();
                for (index, point) in points.iter().enumerate() {
                    if index > 0 {
                        html.push(' ');
                    }
                    write!(html, "{},{}", svg_number(point.x), svg_number(point.y)).unwrap();
                }
                html.push_str("\"/>");
            }
            Primitive::Polygon { points, fill } => {
                write!(html, "<polygon fill=\"{}\" points=\"", fill.hex()).unwrap();
                for (index, point) in points.iter().enumerate() {
                    if index > 0 {
                        html.push(' ');
                    }
                    write!(html, "{},{}", svg_number(point.x), svg_number(point.y)).unwrap();
                }
                html.push_str("\"/>");
            }
            Primitive::Sector {
                center,
                radius,
                start_angle,
                end_angle,
                fill,
                stroke,
            } => {
                let span = end_angle - start_angle;
                let (x1, y1) = (
                    center.x + radius * start_angle.cos(),
                    center.y + radius * start_angle.sin(),
                );
                let (x2, y2) = (
                    center.x + radius * end_angle.cos(),
                    center.y + radius * end_angle.sin(),
                );
                write!(
                    html,
                    "<path fill=\"{}\" d=\"M {} {} L {} {}",
                    fill.hex(),
                    svg_number(center.x),
                    svg_number(center.y),
                    svg_number(x1),
                    svg_number(y1)
                )
                .unwrap();
                if span > std::f32::consts::PI {
                    // A single SVG arc would have to use its large-arc flag.
                    // Draw two arcs through the midpoint instead: this stays
                    // filled even when coordinates round start and end equal.
                    let middle = (start_angle + end_angle) * 0.5;
                    let (xm, ym) = (
                        center.x + radius * middle.cos(),
                        center.y + radius * middle.sin(),
                    );
                    write!(
                        html,
                        " A {} {} 0 0 1 {} {} A {} {} 0 0 1 {} {}",
                        svg_number(*radius),
                        svg_number(*radius),
                        svg_number(xm),
                        svg_number(ym),
                        svg_number(*radius),
                        svg_number(*radius),
                        svg_number(x2),
                        svg_number(y2),
                    )
                    .unwrap();
                } else {
                    write!(
                        html,
                        " A {} {} 0 0 1 {} {}",
                        svg_number(*radius),
                        svg_number(*radius),
                        svg_number(x2),
                        svg_number(y2),
                    )
                    .unwrap();
                }
                html.push_str(" Z\"");
                if let Some(stroke) = stroke {
                    write!(
                        html,
                        " stroke=\"{}\" stroke-width=\"{}\"",
                        stroke.color.hex(),
                        svg_number(stroke.width)
                    )
                    .unwrap();
                }
                html.push_str("/>");
            }
            Primitive::Text {
                x,
                y,
                text,
                size,
                color,
                align,
            } => {
                let anchor = match align {
                    TextAlign::Left => "start",
                    TextAlign::Center => "middle",
                    TextAlign::Right => "end",
                };
                write!(
                    html,
                    "<text x=\"{}\" y=\"{}\" font-size=\"{}\" fill=\"{}\" text-anchor=\"{}\" dominant-baseline=\"central\">",
                    svg_number(*x),
                    svg_number(*y),
                    svg_number(*size),
                    color.hex(),
                    anchor
                )
                .unwrap();
                escaped(html, text, false);
                html.push_str("</text>");
            }
        }
    }
    html.push_str("</svg></figure>\n");
}

static HTML_TAGS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<!--[^>]*-->|<[^>]+>").unwrap());

fn significant(number: f64) -> String {
    let exponent = number.log10().floor() as i32;
    if exponent < -4 {
        let mantissa = format!("{:.5}", number * 10_f64.powi(-exponent));
        return format!(
            "{}e-{abs:02}",
            mantissa.trim_end_matches('0').trim_end_matches('.'),
            abs = -exponent
        );
    }
    let decimals = (5 - exponent).max(0) as usize;
    let value = format!("{number:.decimals$}");
    if value.contains('.') {
        value.trim_end_matches('0').trim_end_matches('.').to_owned()
    } else {
        value
    }
}

fn title_attr(html: &mut String, title: &str) {
    if !title.is_empty() {
        html.push_str(" title=\"");
        entity_text(html, title);
        html.push('"');
    }
}

fn escaped(html: &mut String, raw: &str, apostrophe: bool) {
    let mut start = 0;
    for (offset, c) in raw.char_indices() {
        let entity = match c {
            '&' => "&amp;",
            '<' => "&lt;",
            '>' => "&gt;",
            '"' => "&quot;",
            '\'' if apostrophe => "&#x27;",
            _ => continue,
        };
        html.push_str(&raw[start..offset]);
        html.push_str(entity);
        start = offset + c.len_utf8();
    }
    html.push_str(&raw[start..]);
}

fn entity_text(html: &mut String, raw: &str) {
    escaped(html, &html_escape::decode_html_entities(raw), false);
}

fn safe_browser_url(raw: &str) -> &str {
    let decoded = decoded_url(raw);
    let normalized: String = decoded
        .trim()
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect::<String>()
        .to_ascii_lowercase();
    let harmful = [
        "javascript:",
        "vbscript:",
        "file:",
        "data:",
        "feed:",
        "jar:",
        "livescript:",
        "mocha:",
        "ms-its:",
        "mk:",
        "res:",
        "view-source:",
    ];
    let safe_data = [
        "data:image/gif;",
        "data:image/png;",
        "data:image/jpeg;",
        "data:image/webp;",
    ];
    if harmful
        .iter()
        .any(|protocol| normalized.starts_with(protocol))
        && !safe_data
            .iter()
            .any(|protocol| normalized.starts_with(protocol))
    {
        "#harmful-link"
    } else {
        raw
    }
}

static RAW_HTML_TAG: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?s)<!--.*?-->|</?(?P<tag>[a-zA-Z][a-zA-Z0-9]*)(?P<attrs>(?:[^<>"']|"[^"]*"|'[^']*')*)>"#).unwrap()
});
static RAW_HTML_ATTR: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^\s+([A-Za-z][A-Za-z0-9_-]*)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>]+)))?"#)
        .unwrap()
});

fn raw_html(output: &mut String, text: &str) {
    let mut cursor = 0;
    for captures in RAW_HTML_TAG.captures_iter(text) {
        let whole = captures.get(0).unwrap();
        entity_text(output, &text[cursor..whole.start()]);
        let raw = whole.as_str();
        if let Some(tag) = captures.name("tag") {
            let tag = tag.as_str().to_ascii_lowercase();
            let attrs = captures.name("attrs").unwrap().as_str();
            if allowed_tag(&tag) && allowed_attributes(&tag, attrs) {
                output.push_str(raw);
            } else {
                escaped(output, raw, false);
            }
        } else if raw
            .strip_prefix("<!--")
            .and_then(|s| s.strip_suffix("-->"))
            .is_some_and(|content| !content.contains("--") && !content.starts_with(['>', '-']))
        {
            output.push_str(raw);
        } else {
            escaped(output, raw, false);
        }
        cursor = whole.end();
    }
    entity_text(output, &text[cursor..]);
}

fn allowed_tag(tag: &str) -> bool {
    matches!(
        tag,
        "a" | "abbr"
            | "b"
            | "bdi"
            | "bdo"
            | "blockquote"
            | "br"
            | "caption"
            | "cite"
            | "code"
            | "col"
            | "colgroup"
            | "dd"
            | "del"
            | "details"
            | "dfn"
            | "div"
            | "dl"
            | "dt"
            | "em"
            | "figcaption"
            | "figure"
            | "h1"
            | "h2"
            | "h3"
            | "h4"
            | "h5"
            | "h6"
            | "hr"
            | "i"
            | "img"
            | "ins"
            | "kbd"
            | "li"
            | "mark"
            | "ol"
            | "p"
            | "pre"
            | "q"
            | "rp"
            | "rt"
            | "ruby"
            | "s"
            | "samp"
            | "small"
            | "span"
            | "strong"
            | "sub"
            | "summary"
            | "sup"
            | "table"
            | "tbody"
            | "td"
            | "tfoot"
            | "th"
            | "thead"
            | "time"
            | "tr"
            | "u"
            | "ul"
            | "var"
            | "wbr"
    )
}

fn allowed_attributes(tag: &str, mut attrs: &str) -> bool {
    loop {
        if matches!(attrs.trim(), "" | "/") {
            return true;
        }
        let Some(matches) = RAW_HTML_ATTR.captures(attrs) else {
            return false;
        };
        let key = matches[1].to_ascii_lowercase();
        let valid = match key.as_str() {
            "href" if tag == "a" => safe_raw_url(attribute_value(&matches), true),
            "src" if tag == "img" => safe_raw_url(attribute_value(&matches), false),
            "id" | "class" | "title" | "lang" | "dir" | "role" | "alt" | "width" | "height"
            | "align" | "colspan" | "rowspan" | "scope" | "start" | "open" | "datetime" => true,
            key if key.starts_with("aria-") || key.starts_with("data-") => true,
            _ => false,
        };
        if !valid {
            return false;
        }
        attrs = &attrs[matches.get(0).unwrap().end()..];
    }
}

fn attribute_value<'a>(matches: &regex::Captures<'a>) -> &'a str {
    (2..=4)
        .find_map(|i| matches.get(i))
        .map(|m| m.as_str())
        .unwrap_or_default()
}

fn safe_raw_url(raw: &str, mailto: bool) -> bool {
    let decoded = html_escape::decode_html_entities(raw);
    let url = decoded_url(&decoded);
    let url = url.trim();
    if url.chars().any(|c| c.is_control()) || url.contains('\\') {
        return false;
    }
    if let Some((scheme, _)) = url.split_once(':') {
        if !scheme.contains(['/', '?', '#']) {
            return scheme.eq_ignore_ascii_case("https")
                || scheme.eq_ignore_ascii_case("http")
                || (mailto && scheme.eq_ignore_ascii_case("mailto"));
        }
    }
    let leading_path = url.split(['/', '?', '#']).next().unwrap_or_default();
    !leading_path.contains('&')
}
