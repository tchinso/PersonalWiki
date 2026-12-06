use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Seek, Write},
    path::{Path as FilePath, PathBuf},
    sync::LazyLock,
};

use anyhow::{Result, bail};
use axum::{
    Json,
    body::Body,
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use minijinja::context;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use regex::Regex;
use serde_json::json;
use tokio_util::io::ReaderStream;
use wiki_language::casefold;
use wiki_storage::{Document, WikiDb, normalize_newlines};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use crate::{
    browser::python_text,
    web::{
        App, OBJECT_REQUIRED, Params, Shared, content_disposition, escape_html, form, json_object,
        markdown_html, page, request_host, safe_file, static_bytes, work,
    },
};

static FILE_REFS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\[\[\s*file/").expect("valid file references"));
static ASSET_LINK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)(\b(?:src|href)\s*=\s*)(?:"(/(?:img|file)/[^"]*)"|'(/(?:img|file)/[^']*)')"#)
        .expect("valid asset link")
});
const ZIP_PATH_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~')
    .remove(b'/');

fn local_slug(address: &str) -> Result<String> {
    let address = address.trim();
    if address.is_empty() {
        bail!("내보낼 문서 주소를 입력해 주세요.");
    }
    let path = if address.starts_with('/') && !address.starts_with("//") {
        address
    } else if let Some(relative_authority) = address.strip_prefix("//") {
        &relative_authority[relative_authority
            .find(['/', '?', '#'])
            .unwrap_or(relative_authority.len())..]
    } else {
        let (scheme, after_scheme) = address.split_once("://").unwrap_or(("http", address));
        if !matches!(casefold(scheme).as_str(), "http" | "https") {
            bail!("http 또는 https 형식의 문서 주소만 사용할 수 있습니다.");
        }
        let boundary = after_scheme
            .find(['/', '?', '#'])
            .unwrap_or(after_scheme.len());
        let authority = &after_scheme[..boundary];
        let (user, host_port) = authority.rsplit_once('@').unwrap_or(("", authority));
        let (host, port) = if let Some(ipv6) = host_port.strip_prefix('[') {
            let Some((host, rest)) = ipv6.split_once(']') else {
                bail!("이 PersonalWiki의 로컬 문서 주소만 내보낼 수 있습니다.");
            };
            (host, rest.strip_prefix(':').unwrap_or(rest))
        } else {
            host_port.split_once(':').unwrap_or((host_port, ""))
        };
        if !matches!(
            host.to_ascii_lowercase().as_str(),
            "localhost" | "127.0.0.1" | "::1"
        ) {
            bail!("이 PersonalWiki의 로컬 문서 주소만 내보낼 수 있습니다.");
        }
        if user.split(':').any(|part| !part.is_empty()) {
            bail!("사용자 정보가 포함된 주소는 사용할 수 없습니다.");
        }
        if !port.is_empty()
            && (!port.bytes().all(|digit| digit.is_ascii_digit()) || port.parse::<u16>().is_err())
        {
            bail!("포트 번호가 올바르지 않습니다.");
        }
        &after_scheme[boundary..]
    };
    let path = path.split(['?', '#']).next().unwrap_or_default();
    let decoded = percent_decode_str(path).decode_utf8_lossy();
    let Some(slug) = decoded.strip_prefix("/doc/") else {
        bail!("주소는 /doc/문서주소 형식이어야 합니다.");
    };
    let slug = slug.trim_matches('/');
    if slug.is_empty() || slug.contains('\0') {
        bail!("문서 주소에 문서명이 없습니다.");
    }
    if slug.split('/').any(|part| matches!(part, "." | "..")) {
        bail!("안전하지 않은 문서 경로는 사용할 수 없습니다.");
    }
    Ok(slug.to_owned())
}

fn source(db: &WikiDb, address: &str) -> Result<(Document, String)> {
    let slug = local_slug(address)?;
    let Some(doc) = db.fetch_doc(&slug)? else {
        bail!("해당 주소의 문서를 찾을 수 없습니다.");
    };
    let Some(content) = db.read_document_if_exists(&doc.slug)? else {
        bail!("문서 원본 파일을 찾을 수 없습니다.");
    };
    Ok((doc, content))
}

fn asset_path(root: &FilePath, url: &str) -> Result<(PathBuf, String, bool)> {
    let decoded = percent_decode_str(url).decode_utf8_lossy();
    let (dir, relative, is_image) = if let Some(relative) = decoded.strip_prefix("/img/") {
        ("img", relative, true)
    } else if let Some(relative) = decoded.strip_prefix("/file/") {
        ("file", relative, false)
    } else {
        bail!("지원하지 않는 로컬 자산 주소입니다: {url}");
    };
    let relative = relative.replace('\\', "/");
    if relative.starts_with('/')
        || relative.contains([':', '\0'])
        || relative.split('/').any(|part| part == "..")
    {
        bail!("안전하지 않은 자산 경로입니다: {url}");
    }
    let relative = relative
        .split('/')
        .filter(|part| !matches!(*part, "" | "."))
        .collect::<Vec<_>>()
        .join("/");
    if relative.is_empty() {
        bail!("안전하지 않은 자산 경로입니다: {url}");
    }
    let source = match safe_file(&root.join(dir), &relative) {
        Ok(source) => source,
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            bail!("안전하지 않은 자산 경로입니다: {url}")
        }
        Err(_) => bail!("문서가 참조하는 파일을 찾을 수 없습니다: {decoded}"),
    };
    Ok((source, format!("assets/{dir}/{relative}"), is_image))
}

fn rewrite_assets(
    html: &str,
    mut rewrite: impl FnMut(&str, &str) -> Result<String>,
) -> Result<String> {
    let mut output = String::with_capacity(html.len());
    let mut previous = 0;
    for captures in ASSET_LINK.captures_iter(html) {
        let whole = captures.get(0).expect("entire match");
        let (quote, url) = if let Some(url) = captures.get(2) {
            ('"', url)
        } else {
            ('\'', captures.get(3).expect("single quoted link"))
        };
        output.push_str(&html[previous..whole.start()]);
        output.push_str(&captures[1]);
        output.push(quote);
        let decoded = html_escape::decode_html_entities(url.as_str());
        let (path, suffix) = decoded.split_at(decoded.find(['?', '#']).unwrap_or(decoded.len()));
        html_escape::encode_quoted_attribute_to_string(rewrite(path, suffix)?, &mut output);
        output.push(quote);
        previous = whole.end();
    }
    output.push_str(&html[previous..]);
    Ok(output)
}

fn shell(doc: &Document, content: &str, inline: bool) -> String {
    let title = escape_html(&doc.title);
    let created = escape_html(&doc.created_at);
    let updated = escape_html(&doc.updated_at);
    let tags = doc
        .tags
        .iter()
        .map(|tag| format!("<span class=\"tag\">#{}</span>", escape_html(tag)))
        .collect::<String>();
    let (style, script) = if inline {
        let css = normalize_newlines(
            std::str::from_utf8(static_bytes("style.css").expect("embedded CSS"))
                .expect("UTF-8 CSS"),
        );
        let script = normalize_newlines(
            std::str::from_utf8(static_bytes("wiki.js").expect("embedded script"))
                .expect("UTF-8 script"),
        );
        (
            format!("<style>\n{css}\n</style>"),
            format!("<script>\n{script}\n</script>"),
        )
    } else {
        (
            "<link rel=\"stylesheet\" href=\"assets/style.css\">".into(),
            "<script src=\"assets/wiki.js\" defer></script>".into(),
        )
    };
    format!(
        r#"<!doctype html>
<html lang="ko">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{title} | Personal Wiki</title>
  {style}
</head>
<body class="app-shell page-exported-doc">
  <main class="container">
    <section class="panel">
      <header class="doc-header">
        <div>
          <p class="eyebrow">Exported Document</p>
          <h1>{title}</h1>
          <p class="muted">생성: {created} / 수정: {updated}</p>
          <div class="tag-row">{tags}</div>
        </div>
      </header>
      <article class="markdown-body">{content}</article>
    </section>
  </main>
  {script}
</body>
</html>
"#
    )
}

fn single_file(root: &FilePath, doc: &Document, html: &str) -> Result<Vec<u8>> {
    let mut images = HashMap::new();
    let rewritten = rewrite_assets(html, |url, suffix| {
        let (path, _, is_image) = asset_path(root, url)?;
        if !is_image {
            return Ok(format!("{url}{suffix}"));
        }
        let fragment = suffix.find('#').map_or("", |start| &suffix[start..]);
        if let Some(data) = images.get(&path) {
            return Ok(format!("{data}{fragment}"));
        }
        let mime = mime_guess::from_path(&path).first_or_octet_stream();
        let mut data = format!(
            "data:{mime};base64,{}",
            STANDARD.encode(std::fs::read(&path)?)
        );
        images.insert(path, data.clone());
        data.push_str(fragment);
        Ok(data)
    })?;
    Ok(shell(doc, &rewritten, true).into_bytes())
}

fn zip_file(root: &FilePath, doc: &Document, html: &str) -> Result<File> {
    let mut output = ZipWriter::new(tempfile::tempfile()?);
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    let mut copied = HashSet::new();
    let rewritten = rewrite_assets(html, |url, suffix| {
        let (path, name, _) = asset_path(root, url)?;
        if copied.insert(name.clone()) {
            output.start_file(
                &name,
                options.large_file(path.metadata()?.len() >= u64::from(u32::MAX)),
            )?;
            io::copy(&mut File::open(path)?, &mut output)?;
        }
        Ok(format!(
            "{}{suffix}",
            utf8_percent_encode(&name, ZIP_PATH_ESCAPE)
        ))
    })?;
    for name in ["style.css", "wiki.js"] {
        output.start_file(format!("assets/{name}"), options)?;
        output.write_all(static_bytes(name).expect("embedded static file"))?;
    }
    output.start_file("index.html", options)?;
    output.write_all(shell(doc, &rewritten, false).as_bytes())?;
    let mut file = output.finish()?;
    file.rewind()?;
    Ok(file)
}

fn render_tool(
    app: &App,
    db: &WikiDb,
    query: &Params,
    endpoint: &str,
    address: &str,
    error: Option<&str>,
    pending: &str,
    confirm: bool,
) -> Result<Response> {
    Ok(page(app.render(db, "package_tool.html", endpoint, query, context! {
        error, document_address => address, needs_confirmation => confirm, pending_format => pending,
    })?))
}

pub async fn tool(State(state): State<Shared>, request: Request) -> Response {
    let query = Params::from_url(request.uri().query().unwrap_or_default());
    let address = format!(
        "http://{}/doc/",
        request_host(request.headers(), request.uri())
    );
    work(state, move |app| {
        app.store
            .read(|db| render_tool(app, db, &query, "package_tool", &address, None, "", false))
    })
    .await
}

pub async fn check(State(state): State<Shared>, request: Request) -> Response {
    let Some(payload) = json_object(&state, request, usize::MAX).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"ok":false, "error":OBJECT_REQUIRED})),
        )
            .into_response();
    };
    let address = payload
        .get("document_address")
        .map(python_text)
        .unwrap_or_default();
    work(state, move |app| app.store.read(|db| {
        match source(db, &address) {
            Ok((doc, content)) => {
                let file_count = FILE_REFS.find_iter(&content).count();
                Ok(Json(json!({"ok":true, "title":doc.title, "has_files":file_count > 0, "file_count":file_count})).into_response())
            }
            Err(error) => Ok((StatusCode::BAD_REQUEST, Json(json!({"ok":false, "error":error.to_string()}))).into_response()),
        }
    })).await
}

pub async fn download(State(state): State<Shared>, request: Request) -> Response {
    let (query, values) = match form(&state, request).await {
        Ok(values) => values,
        Err(response) => return response,
    };
    work(state, move |app| {
        let address = values.get("document_address").trim();
        let format = casefold(values.get("export_format").trim());
        let confirmed = values.get("confirmed_files") == "1";
        let build = || -> Result<Response> {
            let (doc, html, root) = app.store.read(|db| {
                let (doc, content) = source(db, address)?;
                if !matches!(format.as_str(), "zip" | "html") {
                    bail!("내보내기 형식을 선택해 주세요.");
                }
                let html = if format == "html" && !confirmed && FILE_REFS.is_match(&content) {
                    None
                } else {
                    Some(markdown_html(db, &content))
                };
                Ok((doc, html, db.data_dir.clone()))
            })?;
            let Some(html) = html else {
                let warning = "첨부 파일 링크([[file/... ]])는 단일 HTML에 포함되지 않습니다. 계속하려면 다시 확인해 주세요.";
                return app.store.read(|db| {
                    Ok((StatusCode::CONFLICT, render_tool(app, db, &query, "package_export", address, Some(warning), "html", true)?).into_response())
                });
            };
            let (body, length, mime) = if format == "zip" {
                let file = zip_file(&root, &doc, &html)?;
                let length = file.metadata()?.len();
                let body = Body::from_stream(ReaderStream::new(tokio::fs::File::from_std(file)));
                (body, length, "application/zip")
            } else {
                let bytes = single_file(&root, &doc, &html)?;
                let length = bytes.len() as u64;
                (Body::from(bytes), length, "text/html; charset=utf-8")
            };
            let headers = [
                (header::CONTENT_TYPE, HeaderValue::from_static(mime)),
                (header::CONTENT_DISPOSITION, content_disposition(&format!("{}.{format}", doc.slug))),
                (header::CACHE_CONTROL, HeaderValue::from_static("no-cache, max-age=0")),
                (header::CONTENT_LENGTH, HeaderValue::from(length)),
            ];
            Ok((headers, body).into_response())
        };
        match build() {
            Ok(response) => Ok(response),
            Err(error) => app.store.read(|db| {
                Ok((StatusCode::BAD_REQUEST, render_tool(app, db, &query,
                    "package_export", address, Some(&error.to_string()), &format, false)?).into_response())
            }),
        }
    }).await
}
