use std::{path::Path, process::Command};

use serde_json::Value;
use wiki_markdown::{RenderContext, TagDocument, extract_references, render_ast, render_html};

fn context() -> RenderContext<'static> {
    RenderContext {
        resolve_doc_reference: &|reference| {
            let slug = match reference {
                "Known" => "known",
                "Template" => "template",
                "Circular" => "circular",
                "Broken File" => "absent",
                "한글" => "한글",
                _ => return None,
            };
            Some(slug.to_owned())
        },
        read_document: &|slug| {
            let source = match slug {
                "known" => "# Known",
                "template" => {
                    "## Template heading\n\nTemplate **body**\n\n{{Circular}} and ||{{Circular}}||\n"
                }
                "circular" => "{{Template}}\n",
                _ => return None,
            };
            Some(source.to_owned())
        },
        list_tag_documents: &|tag| {
            if tag == "important" {
                [("Known", "known"), ("'한글' & 日本語", "한글")]
                    .into_iter()
                    .map(|(title, slug)| TagDocument {
                        title: title.to_owned(),
                        slug: slug.to_owned(),
                    })
                    .collect()
            } else {
                Vec::new()
            }
        },
    }
}

fn cases() -> Vec<Value> {
    if let Some(python) = std::env::var_os("PERSONALWIKI_REFERENCE_PYTHON") {
        let script = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("reference_fixtures.py");
        let output = Command::new(python)
            .arg(script)
            .arg("--corpus")
            .env("PYTHONIOENCODING", "utf-8")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        serde_json::from_str(include_str!("reference_fixtures.json")).unwrap()
    }
}

fn difference(actual: &Value, expected: &Value, path: &str) -> Option<String> {
    if actual == expected {
        return None;
    }
    if let (Some(actual), Some(expected)) = (actual.as_object(), expected.as_object()) {
        if actual.keys().eq(expected.keys()) {
            return expected.iter().find_map(|(key, value)| {
                difference(&actual[key], value, &format!("{path}.{key}"))
            });
        }
    }
    if let (Some(actual), Some(expected)) = (actual.as_array(), expected.as_array()) {
        let first = actual
            .iter()
            .zip(expected)
            .enumerate()
            .find_map(|(index, (a, e))| difference(a, e, &format!("{path}[{index}]")));
        if first.is_some() {
            return first;
        }
        return Some(format!(
            "{path} had {} elements, expected {}",
            actual.len(),
            expected.len()
        ));
    }
    Some(format!("{path} was {actual}, expected {expected}"))
}

#[test]
fn reference_html_and_native_ast() {
    let mut mismatches = Vec::new();
    for case in cases() {
        let name = case["case"].as_str().unwrap();
        let source = case["source"].as_str().unwrap();
        let actual = serde_json::to_value(render_ast(source, &context())).unwrap();
        if let Some(detail) = difference(&actual, &case["ast"], "ast") {
            mismatches.push(format!("{name} {detail}"));
        }
        let actual = render_html(source, &context());
        if Some(actual.as_str()) != case["html"].as_str() {
            let expected = case["html"].as_str().unwrap();
            let prefix = actual
                .chars()
                .zip(expected.chars())
                .take_while(|(a, e)| a == e)
                .count();
            let excerpt = |s: &str| {
                s.chars()
                    .skip(prefix.saturating_sub(16))
                    .take(128)
                    .collect::<String>()
            };
            mismatches.push(format!(
                "{name} html at character {prefix}\n  Rust {:?}\n  Python {:?}",
                excerpt(&actual),
                excerpt(expected)
            ));
        }
        let references = serde_json::to_value(extract_references(source)).unwrap();
        if let Some(detail) = difference(&references, &case["references"], "references") {
            mismatches.push(format!("{name} {detail}"));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn table_cells_span_consecutive_rows_within_their_column_layout() {
    let source = "\
| = |
| --- |
| Intro |
| --- | --- | --- |
| A | **Shared** | One |
| B |=| Two |
| C | = | Three |
| --- | --- | --- |
| \\= | = | == |
| --- | --- |
| = | Right |
";
    let ast = render_ast(source, &context());
    let table = &ast[0];
    let rows = &table.children[1].children;
    let shared = &rows[1].children[1];
    assert_eq!(shared.attrs["rowspan"], 3);
    assert_eq!(shared.attrs["colspan"], 2);
    assert_eq!(rows[2].children.len(), 2);
    assert_eq!(rows[3].children.len(), 2);
    assert_eq!(rows[4].children.len(), 3);
    assert_eq!(rows[5].children.len(), 2);

    let html = render_html(source, &context());
    assert!(html.contains("<th colspan=\"4\">=</th>"), "{html}");
    assert!(html.contains("<td colspan=\"2\" rowspan=\"3\"><strong>Shared</strong></td>"));
    assert!(html.contains("<td>B</td>\n  <td>Two</td>"));
    assert!(html.contains("<td>C</td>\n  <td>Three</td>"));
    assert!(html.contains("<td>=</td>\n  <td colspan=\"2\">=</td>\n  <td>==</td>"));
    assert_eq!(html.matches("rowspan=").count(), 1);
}

#[test]
fn spanning_header_cells_share_an_html_row_group_with_the_body() {
    let source = "| Label | Value |\n| --- | --- |\n|=|=|\n| Next | Row |\n";
    let ast = render_ast(source, &context());
    let table = &ast[0];
    assert_eq!(table.children[0].children[0].attrs["rowspan"], 2);
    assert!(table.children[1].children[0].children.is_empty());
    assert_eq!(
        render_html(source, &context()),
        "<table>\n<tbody>\n<tr>\n  <th rowspan=\"2\">Label</th>\n  <th rowspan=\"2\">Value</th>\n\
         </tr>\n<tr>\n</tr>\n<tr>\n  <td>Next</td>\n  <td>Row</td>\n</tr>\n</tbody>\n</table>\n"
    );
}

#[test]
fn browser_and_native_url_restrictions() {
    let source = concat!(
        "[js](javascript:alert%281%29) [settings](ms-settings:display) ",
        "[shell](shell:AppsFolder) [hidden](java%0ascript:alert%281%29) ",
        "[good](https://example.test/path) <script>alert(1)</script>\n\n",
        "<img src=\"x\" onerror=\"alert(1)\"> <a href=\"javascript:alert(1)\">bad</a>"
    );
    let ast = render_ast(source, &context());
    let urls = ast[0]
        .children
        .iter()
        .filter_map(|node| node.attrs.get("url").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert_eq!(
        urls,
        [
            "#harmful-link",
            "#harmful-link",
            "#harmful-link",
            "#harmful-link",
            "https://example.test/path"
        ]
    );
    let html = render_html(source, &context());
    assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    assert!(html.contains("&lt;img "));
    assert!(html.contains("&lt;a href="));
    assert!(html.contains("href=\"#harmful-link\""));
}

#[test]
fn nested_blocks_are_bounded() {
    let source = format!("{} content", "> ".repeat(10_000));
    let html = render_html(&source, &context());
    assert_eq!(html.matches("<blockquote>").count(), 20);
    assert!(html.contains("&gt; &gt;"));
    assert!(html.contains("content"));
}

#[test]
fn malformed_delimiters_remain_literal() {
    let source = "==open ||open ~~open [[open ".repeat(12_000);
    let actual = render_html(&source, &context());
    assert_eq!(actual, format!("<p>{}</p>\n", source.trim_end()));
}
