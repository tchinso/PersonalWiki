use anyhow::Result;
use axum::{
    Json,
    extract::{Path, Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::{Value, json};
use wiki_language::{
    SpellSample, apply_korean_spell_autofix, casefold, collect_korean_spell_issues,
    korean_spell_warning_message,
};
use wiki_storage::{Document, DocumentSourceMissing, WikiDb, normalize_newlines, parse_tags};

use crate::web::{
    App, OBJECT_REQUIRED, Object, Params, Shared, api_error, api_error_with, json_object,
    markdown_ast, work,
};

const VERSION: u32 = 1;
const NOT_FOUND: &str = "문서를 찾을 수 없습니다.";
pub const TITLE_WARNING: &str = concat!(
    "이 문서는 위키 엔진 한계상 링크 또는 템플릿 해석이 제대로 동작하지 않을 수 있습니다. ",
    "제목이 img/, file/, http://, https:// 로 시작하거나 TOC, TOC1~TOC6이면 내장 문법과 충돌할 수 있습니다.",
);
const TAG_WARNING: &str = "태그를 2개 이상 등록하면 나중에 검색이 더 쉬워집니다. 계속 생성하려면 아래 버튼을 눌러 주세요.";
const MAX_TITLE: usize = 8_192;
const MAX_CONTENT: usize = 1_000_000;
const MAX_SLUG: usize = 512;
const MAX_TAGS: usize = 100;
const MAX_TAG: usize = 256;
const MAX_TAG_TEXT: usize = MAX_TAGS * (MAX_TAG + 1);
const MAX_TAG_BODY: usize = 6 * (MAX_TITLE + MAX_CONTENT + MAX_SLUG + MAX_TAG_TEXT) + 65_536;

pub async fn bootstrap() -> Json<Value> {
    Json(json!({
        "api_version": VERSION,
        "ast": {"available": true, "format": "personalwiki-native-ast-v1"},
        "capabilities": {"documents":true, "search":true, "tags":true, "tag_suggestions":true, "native_render":true},
    }))
}

#[derive(Serialize)]
struct SummaryFields<'a> {
    title: &'a str,
    slug: &'a str,
    tags: &'a [String],
    created_at: Option<&'a str>,
    updated_at: Option<&'a str>,
}

fn summary_fields<'a>(
    title: &'a str,
    slug: &'a str,
    tags: &'a [String],
    created_at: Option<&'a str>,
    updated_at: Option<&'a str>,
) -> SummaryFields<'a> {
    SummaryFields {
        title,
        slug,
        tags,
        created_at: created_at.filter(|value| !value.is_empty()),
        updated_at: updated_at.filter(|value| !value.is_empty()),
    }
}

fn summary(
    title: &str,
    slug: &str,
    tags: &[String],
    created_at: Option<&str>,
    updated_at: Option<&str>,
) -> Value {
    json!(summary_fields(title, slug, tags, created_at, updated_at))
}

fn public_document(doc: &Document, content: &str) -> Value {
    let mut document = summary(
        &doc.title,
        &doc.slug,
        &doc.tags,
        Some(&doc.created_at),
        Some(&doc.updated_at),
    );
    document["content"] = json!(content);
    document["meta"] = if doc.meta.is_object() {
        doc.meta.clone()
    } else {
        json!({})
    };
    document["references"] = json!(doc.references);
    document
}

pub async fn list_documents(State(state): State<Shared>, request: Request) -> Response {
    #[derive(Serialize)]
    struct Page {
        limit: Option<i64>,
        offset: i64,
        total: i64,
        next_offset: Option<i64>,
    }
    #[derive(Serialize)]
    struct DocumentList<'a> {
        api_version: u32,
        documents: &'a [SummaryFields<'a>],
        items: &'a [SummaryFields<'a>],
        pagination: Page,
    }
    let query = Params::from_url(request.uri().query().unwrap_or_default());
    let (limit, offset) = match pagination(&query) {
        Ok(values) => values,
        Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_pagination", message),
    };
    work(state, move |app| {
        let (total, rows) = app.store.read(|db| {
            let total: i64 = db
                .main
                .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))?;
            Ok((total, db.list_docs(limit, offset)?))
        })?;
        let documents = rows
            .iter()
            .map(|item| {
                summary_fields(
                    &item.title,
                    &item.slug,
                    &item.tags,
                    Some(&item.created_at),
                    Some(&item.updated_at),
                )
            })
            .collect::<Vec<_>>();
        let next = offset.saturating_add(documents.len() as i64);
        let next = limit.filter(|_| next < total).map(|_| next);
        Ok(Json(DocumentList {
            api_version: VERSION,
            documents: &documents,
            items: &documents,
            pagination: Page {
                limit,
                offset,
                total,
                next_offset: next,
            },
        })
        .into_response())
    })
    .await
}

fn pagination(params: &Params) -> std::result::Result<(Option<i64>, i64), &'static str> {
    const INVALID: &str = "limit and offset must be non-negative integers.";
    let offset = params.optional("offset").unwrap_or("0").trim();
    let is_number = |value: &str| !value.is_empty() && value.bytes().all(|ch| ch.is_ascii_digit());
    if !is_number(offset) {
        return Err(INVALID);
    }
    let offset = offset.trim_start_matches('0');
    let offset = if offset.is_empty() {
        0
    } else {
        offset
            .parse()
            .map_err(|_| "offset is outside the supported range.")?
    };
    let limit = if let Some(limit) = params.optional("limit") {
        let limit = limit.trim();
        if !is_number(limit) {
            return Err(INVALID);
        }
        Some(
            limit
                .trim_start_matches('0')
                .parse::<i64>()
                .ok()
                .filter(|limit| (1..=1000).contains(limit))
                .ok_or("limit must be between 1 and 1000.")?,
        )
    } else {
        None
    };
    Ok((limit, offset))
}

pub async fn get_document(State(state): State<Shared>, Path(slug): Path<String>) -> Response {
    work(state, move |app| app.store.read(|db| {
        let Some(doc) = db.fetch_doc(&slug)? else { return Ok(document_not_found()) };
        let Some(content) = db.read_document_if_exists(&doc.slug)? else {
            return Ok(source_missing());
        };
        let backlinks = db.find_backlinks(&doc.slug)?.into_iter().map(|link| json!({
            "title":link.title, "slug":link.slug, "updated_at": Some(&link.updated_at).filter(|s| !s.is_empty()), "reasons":link.reasons,
        })).collect::<Vec<_>>();
        Ok(Json(json!({
            "api_version":VERSION, "document":public_document(&doc, &content),
            "ast": markdown_ast(db, &content), "backlinks":backlinks,
        })).into_response())
    })).await
}

#[derive(Default)]
pub struct Submission {
    pub title: String,
    pub content: String,
    pub tags: Vec<String>,
    pub ignore_tag_warning: bool,
    pub spellcheck_action: String,
}

pub struct Validation {
    pub submission: Submission,
    pub title_warning: Option<&'static str>,
    pub issue: Option<ValidationIssue>,
}

pub enum ValidationIssue {
    Input(&'static str, &'static str),
    Tags,
    Spelling {
        warning: String,
        samples: Vec<SpellSample>,
    },
}

pub fn title_warning(title: &str) -> Option<&'static str> {
    let folded = casefold(title.trim());
    (["img/", "file/", "http://", "https://"]
        .iter()
        .any(|prefix| folded.starts_with(prefix))
        || matches!(
            folded.as_str(),
            "toc" | "toc1" | "toc2" | "toc3" | "toc4" | "toc5" | "toc6"
        ))
    .then_some(TITLE_WARNING)
}

pub fn validate(
    db: &WikiDb,
    mut submission: Submission,
    existing: Option<&Document>,
) -> Result<Validation> {
    submission.title = submission.title.trim().to_owned();
    submission.content = normalize_newlines(&submission.content);
    if submission.spellcheck_action == "auto_fix" {
        (submission.title, submission.content) =
            apply_korean_spell_autofix(&submission.title, &submission.content);
    }
    let title_warning = title_warning(&submission.title);
    let issue = if submission.title.is_empty() {
        Some(ValidationIssue::Input(
            "title_required",
            "문서 제목을 입력해 주세요.",
        ))
    } else if db.duplicate_title(&submission.title, existing.map(|doc| doc.id))? {
        Some(ValidationIssue::Input(
            "duplicate_title",
            "같은 제목의 문서가 이미 있습니다.",
        ))
    } else if existing.is_none() && submission.tags.len() < 2 && !submission.ignore_tag_warning {
        Some(ValidationIssue::Tags)
    } else if !matches!(
        submission.spellcheck_action.as_str(),
        "auto_fix" | "save_as_is"
    ) {
        collect_korean_spell_issues(&submission.title, &submission.content).map(|issues| {
            ValidationIssue::Spelling {
                warning: korean_spell_warning_message(issues.count),
                samples: issues.samples,
            }
        })
    } else {
        None
    };
    Ok(Validation {
        submission,
        title_warning,
        issue,
    })
}

pub fn tag_warning() -> &'static str {
    TAG_WARNING
}

type InputResult<T> = std::result::Result<T, &'static str>;

fn string_field<'a>(payload: &'a Object, name: &str) -> Option<&'a str> {
    payload.get(name).map_or(Some(""), Value::as_str)
}

fn string_tags(raw: Option<&Value>) -> Option<Vec<String>> {
    match raw {
        None => Some(Vec::new()),
        Some(Value::String(tags)) => Some(parse_tags(tags)),
        Some(Value::Array(tags)) => {
            let tags: Vec<&str> = tags.iter().map(Value::as_str).collect::<Option<_>>()?;
            Some(parse_tags(&tags.join(",")))
        }
        _ => None,
    }
}

fn submission(payload: &Object) -> InputResult<Submission> {
    let title = string_field(payload, "title").ok_or("title and content must be strings.")?;
    let content = string_field(payload, "content").ok_or("title and content must be strings.")?;
    let tags =
        string_tags(payload.get("tags")).ok_or("tags must be a string or an array of strings.")?;
    let boolean = |field| {
        payload
            .get(field)
            .map_or(Some(false), Value::as_bool)
            .ok_or("ignore_tag_warning and save_as_is must be booleans.")
    };
    let ignore_tag_warning = boolean("ignore_tag_warning")?;
    let save_as_is = boolean("save_as_is")?;
    let mut spellcheck_action =
        string_field(payload, "spellcheck_action").ok_or("spellcheck_action must be a string.")?;
    if save_as_is {
        spellcheck_action = "save_as_is";
    }
    Ok(Submission {
        title: title.to_owned(),
        content: content.to_owned(),
        tags,
        ignore_tag_warning,
        spellcheck_action: spellcheck_action.to_owned(),
    })
}

fn validation_response(
    app: &App,
    db: &WikiDb,
    validation: &Validation,
    issue: &ValidationIssue,
    slug: &str,
) -> Result<Response> {
    let Submission {
        title,
        content,
        tags,
        ..
    } = &validation.submission;
    let suggestions = app.suggestions(db, title, content, tags, slug)?;
    let mut fields = Object::from_iter([
        ("suggested_tags".into(), json!(suggestions)),
        ("title_warning".into(), json!(validation.title_warning)),
        (
            "document".into(),
            json!({ "title":title, "content":content, "tags":tags }),
        ),
    ]);
    Ok(match issue {
        ValidationIssue::Input(code, message) => {
            api_error_with(StatusCode::BAD_REQUEST, code, message, fields)
        }
        ValidationIssue::Tags => {
            fields.insert("warning".into(), json!(TAG_WARNING));
            fields.insert("tag_warning".into(), json!(TAG_WARNING));
            fields.insert("needs_tag_warning_decision".into(), json!(true));
            api_error_with(
                StatusCode::CONFLICT,
                "tag_confirmation_required",
                TAG_WARNING,
                fields,
            )
        }
        ValidationIssue::Spelling { warning, samples } => {
            fields.insert("warning".into(), json!(warning));
            fields.insert("spell_warning".into(), json!(warning));
            fields.insert("spellcheck_samples".into(), json!(samples));
            fields.insert("needs_spellcheck_decision".into(), json!(true));
            api_error_with(
                StatusCode::CONFLICT,
                "spellcheck_confirmation_required",
                warning,
                fields,
            )
        }
    })
}

fn document_not_found() -> Response {
    api_error(StatusCode::NOT_FOUND, "document_not_found", NOT_FOUND)
}

fn source_missing() -> Response {
    api_error(
        StatusCode::CONFLICT,
        "document_source_missing",
        &DocumentSourceMissing.to_string(),
    )
}

fn persistence_failed(error: anyhow::Error, message: &str) -> Response {
    eprintln!("PersonalWikiClient document persistence failed: {error:#}");
    api_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "persistence_failed",
        message,
    )
}

async fn save(state: Shared, slug: Option<String>, request: Request) -> Response {
    let Some(payload) = json_object(&state, request, usize::MAX).await else {
        return api_error(StatusCode::BAD_REQUEST, "invalid_json", OBJECT_REQUIRED);
    };
    let submission = match submission(&payload) {
        Ok(submission) => submission,
        Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_document", message),
    };
    work(state, move |app| app.store.write(|db| {
        let existing = if let Some(slug) = &slug {
            let Some(row) = db.fetch_doc(slug)? else { return Ok(document_not_found()) };
            Some(row)
        } else {
            None
        };
        let validation = validate(db, submission, existing.as_ref())?;
        if let Some(issue) = &validation.issue {
            return validation_response(app, db, &validation, issue, slug.as_deref().unwrap_or_default());
        }
        let Submission { title, content, tags, .. } = validation.submission;
        let saved = match &existing {
            Some(row) => db.update(row, &title, &content, &tags),
            None => db.create(&title, &content, &tags),
        };
        let saved = match saved {
            Ok(saved) => saved,
            Err(error) if error.is::<DocumentSourceMissing>() => return Ok(source_missing()),
            Err(error) => return Ok(persistence_failed(error, "문서를 저장하지 못했습니다.")),
        };
        let warnings: Vec<_> = validation.title_warning.into_iter().collect();
        let status = if existing.is_none() { StatusCode::CREATED } else { StatusCode::OK };
        Ok((status, Json(json!({
            "api_version": VERSION, "document":public_document(&saved, &db.read_document(&saved.slug)?),
            "warnings":warnings, "title_warning":validation.title_warning,
        }))).into_response())
    })).await
}

pub async fn create_document(State(state): State<Shared>, request: Request) -> Response {
    save(state, None, request).await
}

pub async fn update_document(
    State(state): State<Shared>,
    Path(slug): Path<String>,
    request: Request,
) -> Response {
    save(state, Some(slug), request).await
}

pub async fn delete_document(State(state): State<Shared>, Path(slug): Path<String>) -> Response {
    work(state, move |app| {
        app.store.write(|db| {
            let Some(doc) = db.fetch_doc(&slug)? else {
                return Ok(document_not_found());
            };
            if let Err(error) = db.delete(&doc) {
                return Ok(persistence_failed(error, "문서를 삭제하지 못했습니다."));
            }
            Ok(Json(json!({"api_version":VERSION, "deleted":true, "slug":slug})).into_response())
        })
    })
    .await
}

pub async fn list_tags(State(state): State<Shared>) -> Response {
    work(state, |app| {
        app.store.read(|db| {
            let tags = db.list_tags()?;
            Ok(Json(json!({"api_version":VERSION, "tags":tags, "items":tags})).into_response())
        })
    })
    .await
}

pub async fn tag_documents(State(state): State<Shared>, Path(tag): Path<String>) -> Response {
    work(state, move |app| {
        app.store.read(|db| {
            let tag = tag
                .strip_suffix("/documents")
                .filter(|value| !value.is_empty())
                .unwrap_or(&tag);
            let documents = db
                .docs_by_tag(tag)?
                .into_iter()
                .map(|doc| {
                    summary(
                        &doc.title,
                        &doc.slug,
                        &doc.tags,
                        None,
                        Some(&doc.updated_at),
                    )
                })
                .collect::<Vec<_>>();
            Ok(Json(
                json!({"api_version":VERSION, "tag":tag, "documents":documents, "items":documents}),
            )
            .into_response())
        })
    })
    .await
}

pub async fn search(State(state): State<Shared>, request: Request) -> Response {
    #[derive(Serialize)]
    struct Found<'a> {
        #[serde(flatten)]
        document: SummaryFields<'a>,
        excerpt: &'a str,
        matched_tags: &'a [String],
    }
    #[derive(Serialize)]
    struct Search<'a> {
        api_version: u32,
        query: &'a str,
        documents: &'a [Found<'a>],
        results: &'a [Found<'a>],
        items: &'a [Found<'a>],
    }
    let query = Params::from_url(request.uri().query().unwrap_or_default())
        .get("q")
        .trim()
        .to_owned();
    work(state, move |app| {
        let (hits, error) = app.store.read(|db| db.search(&query, 200))?;
        if let Some(error) = error {
            return Ok(api_error_with(
                StatusCode::BAD_REQUEST,
                "invalid_search_query",
                &error,
                Object::from_iter([("results".into(), json!(hits))]),
            ));
        }
        let documents = hits
            .iter()
            .map(|hit| Found {
                document: summary_fields(
                    &hit.title,
                    &hit.slug,
                    &hit.tags,
                    Some(&hit.created_at),
                    Some(&hit.updated_at),
                ),
                excerpt: &hit.excerpt,
                matched_tags: &hit.matched_tags,
            })
            .collect::<Vec<_>>();
        Ok(Json(Search {
            api_version: VERSION,
            query: &query,
            documents: &documents,
            results: &documents,
            items: &documents,
        })
        .into_response())
    })
    .await
}

pub async fn render(State(state): State<Shared>, request: Request) -> Response {
    let Some(mut payload) = json_object(&state, request, usize::MAX).await else {
        return api_error(StatusCode::BAD_REQUEST, "invalid_json", OBJECT_REQUIRED);
    };
    let Some(Value::String(content)) = payload.remove("content") else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_render",
            "content must be a string.",
        );
    };
    work(state, move |app| app.store.read(|db| {
        Ok(Json(json!({"api_version":VERSION, "ast":markdown_ast(db, &normalize_newlines(&content))})).into_response())
    })).await
}

struct Suggestion {
    title: String,
    content: String,
    slug: String,
    tags: Vec<String>,
}

type SuggestionError = (StatusCode, &'static str, &'static str);

fn suggestion(payload: &Object) -> std::result::Result<Suggestion, SuggestionError> {
    const TOO_MANY_TAGS: SuggestionError = (
        StatusCode::PAYLOAD_TOO_LARGE,
        "tag_suggestion_too_large",
        "태그 추천은 최대 100개, 태그당 256자까지 지원합니다.",
    );
    const INVALID_TAGS: SuggestionError = (
        StatusCode::BAD_REQUEST,
        "invalid_tag_suggestion",
        "tags must be a string or an array of strings.",
    );
    const INVALID_TEXT: SuggestionError = (
        StatusCode::BAD_REQUEST,
        "invalid_tag_suggestion",
        "title and content must be strings.",
    );
    let title = string_field(payload, "title").ok_or(INVALID_TEXT)?;
    let content = string_field(payload, "content").ok_or(INVALID_TEXT)?;
    if title.chars().count() > MAX_TITLE || content.chars().count() > MAX_CONTENT {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "tag_suggestion_too_large",
            "태그 추천은 제목 8,192자와 본문 1,000,000자까지 분석합니다.",
        ));
    }
    let slug = match payload.get("slug") {
        None | Some(Value::Null) => "",
        Some(Value::String(slug)) if slug.chars().count() <= MAX_SLUG => slug.trim(),
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "invalid_tag_suggestion",
                "slug must be a string up to 512 characters.",
            ));
        }
    };
    let tags = payload.get("tags");
    let parts: Vec<&str> = match tags {
        None => Vec::new(),
        Some(Value::String(text)) if text.chars().count() <= MAX_TAG_TEXT => {
            text.split(',').collect()
        }
        Some(Value::Array(values)) if values.len() <= MAX_TAGS => values
            .iter()
            .map(Value::as_str)
            .collect::<Option<_>>()
            .ok_or(INVALID_TAGS)?,
        Some(Value::String(_) | Value::Array(_)) => return Err(TOO_MANY_TAGS),
        _ => return Err(INVALID_TAGS),
    };
    if parts.len() > MAX_TAGS
        || parts
            .iter()
            .any(|part| part.trim().chars().count() > MAX_TAG)
    {
        return Err(TOO_MANY_TAGS);
    }
    Ok(Suggestion {
        title: title.trim().to_owned(),
        content: normalize_newlines(content),
        slug: slug.to_owned(),
        tags: parse_tags(&parts.join(",")),
    })
}

async fn suggestions(state: Shared, request: Request, native: bool) -> Response {
    let content_length = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|len| len.to_str().ok())
        .and_then(|len| len.parse::<usize>().ok());
    if content_length.is_none_or(|len| len > MAX_TAG_BODY) {
        return api_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "tag_suggestion_payload_too_large",
            "태그 추천 요청 본문이 너무 큽니다.",
        );
    }
    let Some(payload) = json_object(&state, request, MAX_TAG_BODY).await else {
        return api_error(StatusCode::BAD_REQUEST, "invalid_json", OBJECT_REQUIRED);
    };
    let request = match suggestion(&payload) {
        Ok(request) => request,
        Err((status, code, message)) => return api_error(status, code, message),
    };
    work(state, move |app| {
        app.store.read(|db| {
            let tags = app.suggestions(
                db,
                &request.title,
                &request.content,
                &request.tags,
                &request.slug,
            )?;
            let data = if native {
                json!({"api_version":VERSION, "tags":tags, "suggestions":tags})
            } else {
                json!({"tags":tags})
            };
            Ok(Json(data).into_response())
        })
    })
    .await
}

pub async fn client_suggestions(State(state): State<Shared>, request: Request) -> Response {
    suggestions(state, request, true).await
}

pub async fn browser_suggestions(State(state): State<Shared>, request: Request) -> Response {
    suggestions(state, request, false).await
}
