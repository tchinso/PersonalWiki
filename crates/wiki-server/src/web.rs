use std::{
    cell::RefCell,
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::UNIX_EPOCH,
};

use anyhow::Result;
use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::{ConnectInfo, DefaultBodyLimit, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{MethodRouter, get, post},
};
use minijinja::{Environment, Error, ErrorKind, Value as TemplateValue, context, value::Kwargs};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use wiki_language::{RecommendationCache, RecommendationRequest, casefold};
use wiki_markdown::{
    AstNode, RenderContext, TagDocument, extract_references, render_ast, render_html,
};
use wiki_storage::{WikiDb, WikiStore};

use crate::{browser, client, export, settings};

const PROXY_HEADERS: &[&str] = &[
    "forwarded",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "x-real-ip",
];
const STATIC: &[(&str, &[u8])] = &[
    ("style.css", include_bytes!("../../../static/style.css")),
    ("wiki.js", include_bytes!("../../../static/wiki.js")),
    ("editor.js", include_bytes!("../../../static/editor.js")),
    (
        "package_tool.js",
        include_bytes!("../../../static/package_tool.js"),
    ),
    (
        "table_editor.js",
        include_bytes!("../../../static/table_editor.js"),
    ),
];
const URL_PATH_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~')
    .remove(b'/')
    .remove(b'!')
    .remove(b'$')
    .remove(b'&')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')')
    .remove(b'*')
    .remove(b'+')
    .remove(b',')
    .remove(b':')
    .remove(b';')
    .remove(b'=')
    .remove(b'@');

pub struct App {
    pub store: WikiStore,
    data_dir: PathBuf,
    pub templates: Environment<'static>,
    recommendations: RecommendationCache,
    blocking: Arc<Semaphore>,
}

pub type Shared = Arc<App>;
pub type Object = Map<String, Value>;

impl App {
    pub fn render(
        &self,
        db: &WikiDb,
        template: &str,
        endpoint: &str,
        query: &Params,
        data: TemplateValue,
    ) -> Result<String> {
        let settings = settings::read(&db.data_dir);
        let request = context! { endpoint => endpoint, args => &query.0 };
        Ok(self.templates.get_template(template)?.render(context! {
            request,
            browser_font_css => TemplateValue::from_safe_string(settings.css()),
            ..data
        })?)
    }

    pub fn suggestions(
        &self,
        db: &WikiDb,
        title: &str,
        content: &str,
        tags: &[String],
        slug: &str,
    ) -> Result<Vec<String>> {
        Ok(self.recommendations.recommend_tags(
            &db.main,
            &db.fts,
            &db.token,
            RecommendationRequest {
                title,
                content,
                current_slug: slug,
                existing_tags: tags,
                limit: 25,
            },
        )?)
    }
}

pub fn router(store: WikiStore) -> Result<Router> {
    let data_dir = store.read(|db| Ok(db.data_dir.clone()))?;
    let state = Arc::new(App {
        store,
        data_dir,
        templates: templates()?,
        recommendations: RecommendationCache::default(),
        blocking: Arc::new(Semaphore::new(4)),
    });
    let client_router = Router::new()
        .route("/api/client/bootstrap", get_page(get(client::bootstrap)))
        .route(
            "/api/client/documents",
            get_post(get(client::list_documents).post(client::create_document)),
        )
        .route(
            "/api/client/documents/{*slug}",
            supported_methods(
                get(client::get_document)
                    .put(client::update_document)
                    .delete(client::delete_document),
                "GET, HEAD, PUT, DELETE, OPTIONS",
            ),
        )
        .route("/api/client/tags", get_page(get(client::list_tags)))
        .route(
            "/api/client/tags/{*tag}",
            get_page(get(client::tag_documents)),
        )
        .route("/api/client/search", get_page(get(client::search)))
        .route("/api/client/render", post_page(post(client::render)))
        .route(
            "/api/client/tag-suggestions",
            post_page(post(client::client_suggestions)),
        );
    Ok(Router::new()
        .merge(client_router)
        .route("/", get_page(get(browser::index)))
        .route(
            "/settings",
            get_post(get(browser::settings_get).post(browser::settings_post)),
        )
        .route("/doc/{*slug}", get_page(get(browser::view)))
        .route(
            "/new",
            get_post(get(browser::new_get).post(browser::new_post)),
        )
        .route(
            "/edit/{*slug}",
            get_post(get(browser::edit_get).post(browser::edit_post)),
        )
        .route("/delete/{*slug}", post_page(post(browser::delete)))
        .route("/tag/{*tag}", get_page(get(browser::tag)))
        .route("/search", get_page(get(browser::search)))
        .route("/tool/table", get_page(get(browser::table)))
        .route("/tool/package", get_page(get(export::tool)))
        .route("/api/package/check", post_page(post(export::check)))
        .route("/tool/package/export", post_page(post(export::download)))
        .route("/preview", post_page(post(browser::preview)))
        .route(
            "/api/tag-suggestions",
            post_page(post(client::browser_suggestions)),
        )
        .route("/static/{*name}", get_page(get(static_file)))
        .route("/img/{*name}", get_page(get(image)))
        .route("/file/{*name}", get_page(get(attachment)))
        .route("/favicon.ico", get_page(get(favicon)))
        .fallback(not_found)
        .method_not_allowed_fallback(|| async {
            status_page(
                StatusCode::METHOD_NOT_ALLOWED,
                "The method is not allowed for the requested URL.",
            )
        })
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn(restrict_native))
        .with_state(state))
}

fn supported_methods(route: MethodRouter<Shared>, methods: &'static str) -> MethodRouter<Shared> {
    route.options(move || async move { ([(header::ALLOW, methods)], Html("")) })
}

fn get_page(route: MethodRouter<Shared>) -> MethodRouter<Shared> {
    supported_methods(route, "GET, HEAD, OPTIONS")
}

fn post_page(route: MethodRouter<Shared>) -> MethodRouter<Shared> {
    supported_methods(route, "POST, OPTIONS")
}

fn get_post(route: MethodRouter<Shared>) -> MethodRouter<Shared> {
    supported_methods(route, "GET, HEAD, POST, OPTIONS")
}

async fn restrict_native(request: Request, next: Next) -> Response {
    // Werkzeug decodes paths before running its before-request access check.
    let decoded = percent_encoding::percent_decode_str(request.uri().path()).decode_utf8_lossy();
    if decoded.starts_with("/api/client/") {
        let local = request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .is_some_and(|peer| peer.0.ip().is_loopback());
        let forwarded = PROXY_HEADERS.iter().any(|name| {
            request
                .headers()
                .get_all(*name)
                .iter()
                .any(|value| !value.is_empty())
        });
        if !local || forwarded {
            return api_error(
                StatusCode::FORBIDDEN,
                "localhost_only",
                "PersonalWikiClient API는 localhost 요청만 허용합니다.",
            );
        }
    }
    next.run(request).await
}

pub async fn work(
    state: Shared,
    operation: impl FnOnce(&App) -> Result<Response> + Send + 'static,
) -> Response {
    let Ok(permit) = state.blocking.clone().acquire_owned().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        operation(&state)
    })
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            eprintln!("Request failed: {error:#}");
            status_page(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The server encountered an internal error and was unable to complete your request.",
            )
        }
        Err(error) => {
            eprintln!("Request task failed: {error}");
            status_page(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The server encountered an internal error and was unable to complete your request.",
            )
        }
    }
}

pub fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    api_error_with(status, code, message, Object::new())
}

pub fn api_error_with(
    status: StatusCode,
    code: &str,
    message: &str,
    mut details: Object,
) -> Response {
    details.insert("error".to_owned(), json!(message));
    details.insert("error_code".to_owned(), json!(code));
    details.insert("message".to_owned(), json!(message));
    (status, Json(details)).into_response()
}

pub const OBJECT_REQUIRED: &str = "JSON object body is required.";

async fn decode_body<T: Send + 'static>(
    state: &App,
    bytes: Bytes,
    decode: impl FnOnce(Bytes) -> T + Send + 'static,
) -> Option<T> {
    if bytes.len() <= 65_536 {
        return Some(decode(bytes));
    }
    let permit = state.blocking.clone().acquire_owned().await.ok()?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        decode(bytes)
    })
    .await
    .ok()
}

pub async fn json_object(state: &App, request: Request, limit: usize) -> Option<Object> {
    let is_json = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| {
            let lower = value.trim().to_ascii_lowercase();
            lower == "application/json"
                || (lower.starts_with("application/") && lower.ends_with("+json"))
        });
    if !is_json {
        return None;
    }
    let bytes = to_bytes(request.into_body(), limit).await.ok()?;
    decode_body(state, bytes, |bytes| {
        serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes)).ok()
    })
    .await
    .flatten()
}

#[derive(Default)]
pub struct Params(HashMap<String, String>);

impl Params {
    pub fn from_url(encoded: &str) -> Self {
        let mut params = HashMap::new();
        for (key, value) in form_urlencoded::parse(encoded.as_bytes()) {
            params
                .entry(key.into_owned())
                .or_insert_with(|| value.into_owned());
        }
        Self(params)
    }

    pub fn get(&self, key: &str) -> &str {
        self.optional(key).unwrap_or_default()
    }

    pub fn optional(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }
}

pub async fn form(
    state: &App,
    request: Request,
) -> std::result::Result<(Params, Params), Response> {
    let query = Params::from_url(request.uri().query().unwrap_or_default());
    let mime = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let values = match mime.as_str() {
        "application/x-www-form-urlencoded" => {
            let body = to_bytes(request.into_body(), usize::MAX)
                .await
                .unwrap_or_default();
            decode_body(state, body, |bytes| {
                Params::from_url(&String::from_utf8_lossy(&bytes))
            })
            .await
            .unwrap_or_default()
        }
        "multipart/form-data" => multipart_form(request).await?,
        _ => Params::default(),
    };
    Ok((query, values))
}

async fn multipart_form(request: Request) -> std::result::Result<Params, Response> {
    use axum::extract::{FromRequest, Multipart};
    const MAX_PARTS: usize = 1_000;
    const MAX_FIELD_BYTES: usize = 500_000;
    let too_large = || {
        status_page(
            StatusCode::PAYLOAD_TOO_LARGE,
            "The data value transmitted exceeds the capacity limit.",
        )
    };
    let Ok(mut multipart) = Multipart::from_request(request, &()).await else {
        return Ok(Params::default());
    };
    let mut result = HashMap::new();
    let mut parts = 0;
    loop {
        let mut field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => return Ok(Params(result)),
            Err(_) => return Ok(Params::default()),
        };
        parts += 1;
        if parts > MAX_PARTS {
            return Err(too_large());
        }
        let Some(name) = field
            .name()
            .filter(|_| field.file_name().is_none())
            .map(str::to_owned)
        else {
            continue;
        };
        let mut data = Vec::new();
        loop {
            match field.chunk().await {
                Ok(Some(chunk)) => {
                    if data.len() + chunk.len() > MAX_FIELD_BYTES {
                        return Err(too_large());
                    }
                    data.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(_) => return Ok(Params::default()),
            }
        }
        result
            .entry(name)
            .or_insert_with(|| String::from_utf8_lossy(&data).into_owned());
    }
}

pub fn page(html: String) -> Response {
    Html(html).into_response()
}

pub fn status_page(status: StatusCode, message: &str) -> Response {
    let title = status.canonical_reason().unwrap_or("Error");
    (status, Html(format!("<!doctype html>\n<html lang=en>\n<title>{status}</title>\n<h1>{title}</h1>\n<p>{message}</p>\n"))).into_response()
}

pub async fn not_found() -> Response {
    status_page(
        StatusCode::NOT_FOUND,
        "The requested URL was not found on the server. If you entered the URL manually please check your spelling and try again.",
    )
}

pub fn redirect(location: &str) -> Response {
    let display = escape_html(location);
    let response = Html(format!(
        "<!doctype html>\n<html lang=en>\n<title>Redirecting...</title>\n<h1>Redirecting...</h1>\n<p>You should be redirected automatically to the target URL: <a href=\"{display}\">{display}</a>. If not, click the link.\n"
    ));
    (StatusCode::FOUND, [(header::LOCATION, location)], response).into_response()
}

pub fn escape_html(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&#34;")
        .replace('\'', "&#39;")
}

pub fn doc_url(slug: &str) -> String {
    format!("/doc/{}", utf8_percent_encode(slug, URL_PATH_ESCAPE))
}

fn templates() -> Result<Environment<'static>> {
    let mut env = Environment::new();
    macro_rules! add_template {
        ($($name:literal),+ $(,)?) => {
            $(env.add_template($name, include_str!(concat!("../../../templates/", $name)))?;)+
        };
    }
    add_template!(
        "base.html",
        "edit.html",
        "index.html",
        "not_found.html",
        "package_tool.html",
        "search.html",
        "settings.html",
        "table_editor.html",
        "tag.html",
        "view.html"
    );
    env.add_function(
        "url_for",
        |endpoint: String, kwargs: Kwargs| -> Result<String, Error> {
            let location = match endpoint.as_str() {
                "index" => "/".into(),
                "settings" => "/settings".into(),
                "search" => "/search".into(),
                "table_editor" => "/tool/table".into(),
                "package_tool" => "/tool/package".into(),
                "package_export" => "/tool/package/export".into(),
                "new_doc" => match kwargs.get::<Option<String>>("title")? {
                    Some(title) => format!(
                        "/new?{}",
                        form_urlencoded::Serializer::new(String::new())
                            .append_pair("title", &title)
                            .finish()
                    ),
                    None => "/new".into(),
                },
                "view_doc" => doc_url(&kwargs.get::<String>("slug")?),
                "edit_doc" | "delete_doc" => {
                    let slug = kwargs.get::<String>("slug")?;
                    let prefix = if endpoint == "edit_doc" {
                        "edit"
                    } else {
                        "delete"
                    };
                    format!("/{prefix}/{}", utf8_percent_encode(&slug, URL_PATH_ESCAPE))
                }
                "docs_by_tag" => {
                    let tag = kwargs.get::<String>("tag_name")?;
                    format!("/tag/{}", utf8_percent_encode(&tag, URL_PATH_ESCAPE))
                }
                "static" | "serve_image" => {
                    let filename = kwargs.get::<String>("filename")?;
                    let prefix = if endpoint == "static" {
                        "static"
                    } else {
                        "img"
                    };
                    format!(
                        "/{prefix}/{}",
                        utf8_percent_encode(&filename, URL_PATH_ESCAPE)
                    )
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::InvalidOperation,
                        format!("Unknown route {endpoint}"),
                    ));
                }
            };
            kwargs.assert_all_used()?;
            Ok(location)
        },
    );
    env.add_filter("pretty_time", |value: String| {
        let plain = chrono::NaiveDateTime::parse_from_str(&value, "%Y-%m-%dT%H:%M:%S%.f")
            .or_else(|_| chrono::NaiveDateTime::parse_from_str(&value, "%Y-%m-%d %H:%M:%S%.f"));
        let parsed = plain.or_else(|_| {
            chrono::DateTime::parse_from_rfc3339(&value).map(|time| time.naive_local())
        });
        parsed.map_or(value, |time| time.format("%Y-%m-%d %H:%M").to_string())
    });
    env.set_unknown_method_callback(|_, value, method, args| {
        if method == "get"
            && let [key, default] = args
        {
            let found = value.get_item(key)?;
            return if found.is_undefined() {
                Ok(default.clone())
            } else {
                Ok(found)
            };
        }
        Err(Error::from(ErrorKind::UnknownMethod))
    });
    Ok(env)
}

fn render_with<T>(
    db: &WikiDb,
    markdown: &str,
    render: impl FnOnce(&str, &RenderContext<'_>) -> T,
) -> T {
    let (links, templates) = extract_references(markdown);
    let reference_cache = RefCell::new(
        db.bulk_resolve_references(links.iter().chain(&templates).map(String::as_str))
            .unwrap_or_default(),
    );
    let lookup = |target: &str| {
        let key = casefold(target.trim());
        reference_cache
            .borrow_mut()
            .entry(key)
            .or_insert_with(|| db.resolve_reference(target).ok().flatten())
            .clone()
    };
    let read = |slug: &str| db.read_document_if_exists(slug).ok().flatten();
    let tags = |tag: &str| {
        db.docs_by_tag(tag)
            .unwrap_or_default()
            .into_iter()
            .map(|doc| TagDocument {
                title: doc.title,
                slug: doc.slug,
            })
            .collect()
    };
    render(
        markdown,
        &RenderContext {
            resolve_doc_reference: &lookup,
            read_document: &read,
            list_tag_documents: &tags,
        },
    )
}

pub fn markdown_html(db: &WikiDb, markdown: &str) -> String {
    render_with(db, markdown, render_html)
}

pub fn markdown_ast(db: &WikiDb, markdown: &str) -> Vec<AstNode> {
    render_with(db, markdown, render_ast)
}

pub fn static_bytes(name: &str) -> Option<&'static [u8]> {
    STATIC
        .iter()
        .find(|(file, _)| *file == name)
        .map(|(_, bytes)| *bytes)
}

fn etag(value: impl Hash) -> HeaderValue {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    HeaderValue::from_str(&format!("\"{:x}\"", hasher.finish())).expect("valid ETag")
}

fn cached(headers: &HeaderMap, tag: &HeaderValue) -> bool {
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .any(|candidate| {
            candidate == "*"
                || candidate.strip_prefix("W/").unwrap_or(candidate).as_bytes() == tag.as_bytes()
        })
}

fn cache_headers(response: &mut Response, tag: HeaderValue) {
    response.headers_mut().insert(header::ETAG, tag);
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
}

async fn static_file(
    axum::extract::Path(name): axum::extract::Path<String>,
    request: Request,
) -> Response {
    match static_bytes(&name) {
        Some(bytes) => {
            let mime = if name.ends_with(".js") {
                "text/javascript; charset=utf-8"
            } else {
                "text/css; charset=utf-8"
            };
            let tag = etag(bytes);
            let mut response = if cached(request.headers(), &tag) {
                StatusCode::NOT_MODIFIED.into_response()
            } else {
                embedded_response(request.headers(), mime, bytes, &tag)
            };
            cache_headers(&mut response, tag);
            response
        }
        None => not_found().await,
    }
}

fn embedded_response(
    headers: &HeaderMap,
    mime: &str,
    bytes: &'static [u8],
    tag: &HeaderValue,
) -> Response {
    let bytes = Bytes::from_static(bytes);
    let range = headers.get(header::RANGE).filter(|_| {
        headers
            .get(header::IF_RANGE)
            .is_none_or(|value| value == tag)
    });
    let Some(range) = range else {
        return ([(header::CONTENT_TYPE, mime)], bytes).into_response();
    };
    if let Some(ranges) = range
        .to_str()
        .ok()
        .and_then(|value| http_range_header::parse_range_header(value).ok())
        .and_then(|ranges| ranges.validate(bytes.len() as u64).ok())
        && let [range] = ranges.as_slice()
    {
        let length = bytes.len();
        let (start, end) = (*range.start() as usize, *range.end() as usize);
        return (
            StatusCode::PARTIAL_CONTENT,
            [
                (header::CONTENT_TYPE, mime.to_owned()),
                (
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{end}/{length}"),
                ),
                (header::ACCEPT_RANGES, "bytes".to_owned()),
            ],
            bytes.slice(start..=end),
        )
            .into_response();
    }
    (
        StatusCode::RANGE_NOT_SATISFIABLE,
        [(header::CONTENT_RANGE, format!("bytes */{}", bytes.len()))],
    )
        .into_response()
}

pub fn safe_file(root: &Path, name: &str) -> std::io::Result<PathBuf> {
    let name_path = Path::new(name);
    if name.is_empty()
        || name.contains(['\\', ':', '\0'])
        || name.starts_with('/')
        || name_path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unsafe path",
        ));
    }
    let root = root.canonicalize()?;
    let canonical = root.join(name_path).canonicalize()?;
    if !canonical.starts_with(&root) || !canonical.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unsafe path",
        ));
    }
    Ok(canonical)
}

async fn asset(
    state: Shared,
    directory: &'static str,
    name: String,
    mut request: Request,
) -> Response {
    use tower::ServiceExt;
    let Ok(permit) = state.blocking.clone().acquire_owned().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let asset_name = name.clone();
    let file = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        let _permit = permit;
        let path = safe_file(&state.data_dir.join(directory), &asset_name)?;
        let metadata = path.metadata()?;
        let modified = metadata.modified().ok();
        let tag = etag((&path, metadata.len(), modified));
        Ok((path, tag, modified))
    })
    .await;
    let Ok(Ok((file, tag, modified))) = file else {
        return not_found().await;
    };
    let mut response = if cached(request.headers(), &tag) {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        if request.headers().contains_key(header::IF_NONE_MATCH) {
            request.headers_mut().remove(header::IF_MODIFIED_SINCE);
        }
        if let Some(value) = request.headers().get(header::IF_RANGE) {
            let exact_date = modified.is_some_and(|modified| {
                let expected = value
                    .to_str()
                    .ok()
                    .and_then(|date| httpdate::parse_http_date(date).ok());
                let seconds = |time: std::time::SystemTime| {
                    time.duration_since(UNIX_EPOCH)
                        .ok()
                        .map(|duration| duration.as_secs())
                };
                expected
                    .and_then(seconds)
                    .is_some_and(|date| Some(date) == seconds(modified))
            });
            if value != tag && !exact_date {
                request.headers_mut().remove(header::RANGE);
            }
        }
        let mut response = tower_http::services::ServeFile::new(file)
            .oneshot(request)
            .await
            .map_or_else(
                |_| StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                |response| response.map(Body::new),
            );
        if response.status().is_success() {
            let headers = response.headers_mut();
            headers.insert(
                header::CONTENT_DISPOSITION,
                disposition("inline", name.rsplit('/').next().unwrap_or(&name)),
            );
            if let Some(mime) = headers
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                && mime.starts_with("text/")
                && !mime.contains(';')
                && let Ok(utf8) = HeaderValue::from_str(&format!("{mime}; charset=utf-8"))
            {
                headers.insert(header::CONTENT_TYPE, utf8);
            }
        }
        response
    };
    cache_headers(&mut response, tag);
    response
}

async fn image(
    State(state): State<Shared>,
    axum::extract::Path(name): axum::extract::Path<String>,
    request: Request,
) -> Response {
    asset(state, "img", name, request).await
}

async fn attachment(
    State(state): State<Shared>,
    axum::extract::Path(name): axum::extract::Path<String>,
    request: Request,
) -> Response {
    asset(state, "file", name, request).await
}

async fn favicon(State(state): State<Shared>, request: Request) -> Response {
    asset(state, "img", "icon.ico".to_owned(), request).await
}

pub fn content_disposition(name: &str) -> HeaderValue {
    disposition("attachment", name)
}

fn disposition(kind: &'static str, name: &str) -> HeaderValue {
    use unicode_normalization::UnicodeNormalization;
    const ENCODE: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'!')
        .remove(b'#')
        .remove(b'$')
        .remove(b'&')
        .remove(b'+')
        .remove(b'-')
        .remove(b'.')
        .remove(b'^')
        .remove(b'_')
        .remove(b'`')
        .remove(b'|')
        .remove(b'~');
    let fallback: String = name
        .nfkd()
        .filter(|ch| ch.is_ascii() && !ch.is_ascii_control())
        .collect();
    let fallback = fallback.replace('\\', "\\\\").replace('"', "\\\"");
    let mut header = format!("{kind}; filename=\"{fallback}\"");
    if !name.is_ascii() {
        let encoded = utf8_percent_encode(name, ENCODE);
        header.push_str(&format!("; filename*=UTF-8''{encoded}"));
    }
    HeaderValue::from_str(&header).unwrap_or_else(|_| HeaderValue::from_static(kind))
}

pub fn request_host(headers: &HeaderMap, uri: &axum::http::Uri) -> String {
    headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .or_else(|| uri.authority().map(|authority| authority.as_str()))
        .unwrap_or("127.0.0.1")
        .to_owned()
}
