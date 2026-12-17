use serde_json::Value;
use wiki_markdown::{RenderContext, render_ast, render_html};

fn context() -> RenderContext<'static> {
    RenderContext {
        resolve_doc_reference: &|_| None,
        read_document: &|_| None,
        list_tag_documents: &|_| Vec::new(),
    }
}

const FLOW: &str = "시작 -> 요청 받기\n요청 받기 --성공--> 완료\n요청 받기 --실패--> 재시도\n";
const PIE: &str = "S&P500, 60\nCSI300, 20\nNifty50, 20\n";
const XY: &str = "월, l:게시물, 좋아요\n1월, 120, 300\n2월, 150, 420\n";

fn chart_styles(html: &str) -> Vec<&str> {
    let mut styles = Vec::new();
    let mut rest = html;
    while let Some(start) = rest.find("<figure class=\"wiki-chart wiki-chart--") {
        rest = &rest[start + "<figure class=\"wiki-chart wiki-chart--".len()..];
        let end = rest.find('"').unwrap();
        styles.push(&rest[..end]);
        rest = &rest[end..];
    }
    styles
}

#[test]
fn user_examples_render_as_single_kind_svg_figures() {
    for (kind, source, title) in [
        ("flow", FLOW, "흐름도"),
        ("pie", PIE, "파이 차트"),
        ("xy", XY, "XY 차트"),
    ] {
        let markdown = format!("```{kind}\n{source}```\n");
        let html = render_html(&markdown, &context());
        assert_eq!(chart_styles(&html), [kind], "{html}");
        assert!(
            html.contains(&format!("<figure class=\"wiki-chart wiki-chart--{kind}\">")),
            "{html}"
        );
        assert_eq!(html.matches("<figure").count(), 1, "{html}");
        assert_eq!(html.matches("</figure>").count(), 1, "{html}");
        assert!(html.contains("<svg viewBox=\"0 0 "), "{html}");
        assert!(html.contains("role=\"img\""), "{html}");
        assert!(html.contains(&format!("<title>{title}</title>")), "{html}");
        assert!(!html.contains("<pre>"), "{html}");
        assert!(!html.contains("wiki-chart-error"), "{html}");
    }
}

#[test]
fn flow_svg_contains_nodes_edges_labels_and_arrowheads() {
    let html = render_html(&format!("```flow\n{FLOW}```\n"), &context());
    for text in ["시작", "요청 받기", "완료", "재시도", "성공", "실패"] {
        assert!(html.contains(&format!(">{text}</text>")), "{text}: {html}");
    }
    assert!(html.matches("<rect ").count() >= 4, "{html}");
    assert!(html.matches("<polygon ").count() == 3, "{html}");
    assert!(html.matches("<polyline ").count() == 3, "{html}");
    let success = html.find(">성공</text>").unwrap();
    let failure = html.find(">실패</text>").unwrap();
    assert_ne!(success, failure);
}

#[test]
fn pie_svg_has_percentages_tokens_and_no_quotes_requirement() {
    let html = render_html(&format!("```pie\n{PIE}```\n"), &context());
    assert!(html.contains(">S&amp;P500 60 (60%)</text>"), "{html}");
    assert!(html.contains(">CSI300 20 (20%)</text>"), "{html}");
    assert!(html.contains(">Nifty50 20 (20%)</text>"), "{html}");
    assert!(html.contains("<path "), "{html}");
    assert_eq!(html.matches("<path ").count(), 3, "{html}");
}

#[test]
fn pie_with_one_value_is_a_full_circle() {
    let html = render_html("```pie\nOnly, 5\n```\n", &context());
    assert!(html.contains("<circle "), "{html}");
    assert!(!html.contains("<path "), "{html}");
    assert!(html.contains(">Only 5 (100%)</text>"), "{html}");
}

#[test]
fn xy_svg_mixes_line_and_bar_without_prefix_in_legend() {
    let html = render_html(&format!("```xy\n{XY}```\n"), &context());
    assert!(html.contains(">게시물</text>"), "{html}");
    assert!(html.contains(">좋아요</text>"), "{html}");
    assert!(!html.contains("l:게시물"), "{html}");
    assert!(!html.contains("l:"), "{html}");
    assert!(html.matches("<rect ").count() >= 4, "{html}");
    assert!(html.matches("<polyline ").count() >= 2, "{html}");
    assert!(html.matches("<circle ").count() >= 3, "{html}");
    assert!(
        html.contains(">월</text>") && html.contains(">1월</text>") && html.contains(">2월</text>")
    );
}

#[test]
fn crlf_blank_lines_and_fences_in_blockquotes_are_supported() {
    let crlf = FLOW.replace('\n', "\r\n");
    let markdown = format!("```flow\r\n\r\n{crlf}\r\n```\r\n");
    let html = render_html(&markdown, &context());
    assert_eq!(chart_styles(&html), ["flow"], "{html}");

    let quoted = "> ```pie\n> A, 1\n> B, 3\n> ```\n>\n> After quote\n";
    let html = render_html(quoted, &context());
    assert_eq!(chart_styles(&html), ["pie"], "{html}");
    assert!(html.contains(">A 1 (25%)</text>"), "{html}");
    assert!(html.contains(">B 3 (75%)</text>"), "{html}");
    assert!(html.contains("After quote"), "{html}");

    let spaces = "   ```flow\nA -> B\n   ```\n";
    let html = render_html(spaces, &context());
    assert_eq!(chart_styles(&html), ["flow"], "{html}");
}

#[test]
fn ordinary_code_fences_and_inline_code_keep_rendering() {
    for (markdown, expected) in [
        (
            "```flow hint\nA -> B\n```\n",
            "<pre><code class=\"language-flow\">A -&gt; B\n</code></pre>\n",
        ),
        (
            "```Flow\nA -> B\n```\n",
            "<pre><code class=\"language-Flow\">A -&gt; B\n</code></pre>\n",
        ),
        (
            "```text\nA -> B\n```\n",
            "<pre><code class=\"language-text\">A -&gt; B\n</code></pre>\n",
        ),
        ("    A -> B\n", "<pre><code>A -&gt; B</code></pre>\n"),
        ("`flow A -> B`", "<p><code>flow A -&gt; B</code></p>\n"),
        (
            "```\npie\nA, 1\n```\n",
            "<pre><code>pie\nA, 1\n</code></pre>\n",
        ),
    ] {
        let html = render_html(markdown, &context());
        assert_eq!(html, expected, "{markdown}");
        assert!(!html.contains("wiki-chart"), "{markdown}");
    }
}

#[test]
fn ast_v1_keeps_raw_source_style_and_info_for_charts() {
    for (kind, source) in [("flow", FLOW), ("pie", PIE), ("xy", XY)] {
        let markdown = format!("```{kind}\n{source}```\n");
        let ast = render_ast(&markdown, &context());
        assert_eq!(ast.len(), 1);
        let node = &ast[0];
        assert_eq!(node.kind, wiki_markdown::NodeKind::BlockCode);
        assert_eq!(node.attrs["style"], "fenced");
        assert_eq!(node.attrs["info"], kind);
        assert_eq!(node.text, source);
        assert!(node.children.is_empty());
    }
    let ast = render_ast("```pie\nA, 1\n```\n", &context());
    let value = serde_json::to_value(&ast).unwrap();
    assert_eq!(value[0]["type"], "block_code");
    assert_eq!(value[0]["attrs"]["style"], "fenced");
    assert_eq!(value[0]["attrs"]["info"], "pie");
    assert_eq!(value[0]["text"], "A, 1\n");
    let parsed: Vec<Value> = serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap();
    assert_eq!(parsed[0]["attrs"]["info"], "pie");
}

#[test]
fn user_text_is_escaped_and_never_treated_as_markup() {
    let flow = "A & \"B\" <b> -> C 'd'\n";
    let html = render_html(&format!("```flow\n{flow}```\n"), &context());
    assert_eq!(chart_styles(&html), ["flow"], "{html}");
    assert!(
        html.contains(">A &amp; &quot;B&quot; &lt;b&gt;</text>"),
        "{html}"
    );
    assert!(html.contains(">C 'd'</text>"), "{html}");
    assert!(!html.contains("<b>"), "{html}");

    let pie = "A & B, 1\n<b>C</b>, 2\n";
    let html = render_html(&format!("```pie\n{pie}```\n"), &context());
    assert!(html.contains(">A &amp; B 1 (33.33%)</text>"), "{html}");
    assert!(
        html.contains(">&lt;b&gt;C&lt;/b&gt; 2 (66.67%)</text>"),
        "{html}"
    );
    assert!(!html.contains("<b>"), "{html}");

    let xy = "x, l:A & B\n<1>, 2\n\"q\", 3\n";
    let html = render_html(&format!("```xy\n{xy}```\n"), &context());
    assert!(html.contains(">A &amp; B</text>"), "{html}");
    assert!(html.contains(">&lt;1&gt;</text>"), "{html}");
    assert!(html.contains(">&quot;q&quot;</text>"), "{html}");
    assert!(!html.contains("<1>"), "{html}");
}

#[test]
fn errors_show_reason_line_and_escaped_source_then_continue() {
    let markdown = "Before\n\n```flow\nA -> B -> C\n```\n\n```pie\nA, -1\n```\n\n```xy\nx, a\n1\n```\n\n```text\nstill code\n```\n\nAfter\n";
    let html = render_html(markdown, &context());
    assert_eq!(chart_styles(&html), Vec::<&str>::new(), "{html}");
    assert_eq!(html.matches("wiki-chart-error").count(), 3, "{html}");
    assert!(
        html.contains("1번째 줄: 화살표(-&gt;)는 한 줄에 정확히 하나여야 합니다."),
        "{html}"
    );
    assert!(
        html.contains("1번째 줄: 값은 0 이상이어야 합니다."),
        "{html}"
    );
    assert!(
        html.contains("2번째 줄: 각 행의 열 수가 헤더와 일치하지 않습니다."),
        "{html}"
    );
    assert!(
        html.contains("<pre><code class=\"language-flow\">A -&gt; B -&gt; C\n</code></pre>"),
        "{html}"
    );
    assert!(
        html.contains("<pre><code class=\"language-text\">still code\n</code></pre>"),
        "{html}"
    );
    assert!(
        html.contains("<p>Before</p>") && html.contains("<p>After</p>"),
        "{html}"
    );
    assert!(!html.contains("<svg"), "{html}");

    let escaped = render_html("```pie\nA, <script>\n```\n", &context());
    assert!(!escaped.contains("<script>"), "{escaped}");
    assert!(escaped.contains("&lt;script&gt;"), "{escaped}");

    let after = render_html("```flow\nA --> B\n```\n\n```pie\nA, 1\n```\n", &context());
    assert_eq!(chart_styles(&after), ["pie"], "{after}");
    assert_eq!(after.matches("wiki-chart-error").count(), 1, "{after}");
}

#[test]
fn errors_without_line_numbers_use_block_level_messages() {
    let html = render_html("```pie\nA, 0\nB, 0\n```\n", &context());
    assert!(
        html.contains("0보다 큰 항목이 하나 이상 있어야 합니다."),
        "{html}"
    );
    assert!(!html.contains("번째 줄"), "{html}");
    let html = render_html("```xy\nx, a\n```\n", &context());
    assert!(html.contains("번째 줄"), "{html}");
    let html = render_html("```flow\nA, 1\n```\n", &context());
    assert!(
        html.contains("화살표(-&gt;)는 한 줄에 정확히 하나여야 합니다."),
        "{html}"
    );
}

#[test]
fn multiple_charts_in_one_document_do_not_share_ids() {
    let markdown = format!("```flow\n{FLOW}```\n\n```pie\n{PIE}```\n\n```xy\n{XY}```\n");
    let html = render_html(&markdown, &context());
    assert_eq!(chart_styles(&html), ["flow", "pie", "xy"], "{html}");
    assert_eq!(html.matches("<svg ").count(), 3, "{html}");
    assert!(!html.contains(" url(#"), "{html}");
    assert_eq!(html.matches("<title>").count(), 3, "{html}");
}

#[test]
fn pie_draws_large_arcs_as_two_svg_arcs_and_keeps_tiny_positive_legends() {
    let html = render_html("```pie\nA, 1\nB, 1e-12\n```\n", &context());
    assert_eq!(html.matches("<path ").count(), 1, "{html}");
    assert_eq!(html.matches(" A ").count(), 2, "{html}");
    assert!(html.contains(">A 1 (100%)</text>"), "{html}");
    assert!(html.contains(">B 1e-12 (&lt;0.01%)</text>"), "{html}");
    assert!(html.contains("stroke=\"#fffaf0\""), "{html}");

    let html = render_html("```pie\nA, 1e300\nB, 1e-300\n```\n", &context());
    assert_eq!(html.matches("<path ").count(), 1, "{html}");
    assert_eq!(html.matches(" A ").count(), 2, "{html}");
    assert!(html.contains(">A 1e300 (100%)</text>"), "{html}");
    assert!(html.contains(">B 1e-300 (&lt;0.01%)</text>"), "{html}");
    // A single positive item remains a filled circle, not an arc.
    let html = render_html("```pie\nA, 1e-300\n```\n", &context());
    assert!(html.contains("<circle "), "{html}");
    assert!(!html.contains("<path "), "{html}");
    assert!(html.contains(">A 1e-300 (100%)</text>"), "{html}");
}

#[test]
fn limits_are_enforced_per_block_and_the_rest_still_renders() {
    let mut flow = String::new();
    for index in 0..33 {
        flow.push_str(&format!("N{index} -> N{}\n", index + 1));
    }
    let html = render_html(&format!("```flow\n{flow}```\n\nNormal\n"), &context());
    assert!(
        html.contains("32번째 줄: 흐름도 노드는 최대 32개까지 표시할 수 있습니다."),
        "{html}"
    );
    assert!(html.contains("<p>Normal</p>"), "{html}");
    assert!(!html.contains("<svg"), "{html}");
}
